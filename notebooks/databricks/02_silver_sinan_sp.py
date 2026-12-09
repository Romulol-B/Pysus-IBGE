# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # SINAN — Silver municipal e mensal de SP
# MAGIC Município significa residência (`ID_MN_RESI`). Uma linha é uma
# MAGIC notificação, independentemente da classificação final. Códigos fora da
# MAGIC grade oficial e datas inválidas ficam auditáveis. A contagem anual usa
# MAGIC o ano do arquivo; a série mensal preserva o ano civil da notificação,
# MAGIC inclusive datas de anos adjacentes e mês desconhecido.
# MAGIC Casos graves usam as classificações próprias de cada época e exigem critério
# MAGIC laboratorial ou clínico-epidemiológico. Óbitos exigem dengue confirmada e
# MAGIC evolução `2` (óbito pelo agravo); não representam pessoas deduplicadas.
# MAGIC Flags indeterminadas são contadas separadamente em `*_desconhecidos`;
# MAGIC zero elegíveis não reclassifica esses registros como negativos.

# COMMAND ----------

# MAGIC %run ./setup_pipeline

# COMMAND ----------

for parametro in ("execucao_id", "versao_codigo"):
    dbutils.widgets.text(parametro, "")
EXECUCAO, REVISAO = iniciar_execucao(dbutils.widgets.get("execucao_id"), dbutils.widgets.get("versao_codigo"))

from pyspark.sql import functions as F

BRONZE = "dengue_sus.bronze"
SILVER = "dengue_sus.silver"
ANOS = (2010, 2022)
populacao = ler_tabela(f"{SILVER}.sidra_populacao_sp").filter(F.col("ano").isin(*ANOS))
grade = populacao.select("ano", "codigo_municipio")
exigir_chave(grade, ["ano", "codigo_municipio"], "População SP")
exigir_anos(grade, "População SP", 645)

def codigo(nome):
    valor = F.trim(F.col(nome).cast("string"))
    return F.when(F.length(valor) > 0, valor)

# COMMAND ----------

EXAMES = ("RESUL_SORO", "RESUL_NS1", "RESUL_PCR_", "RESUL_VI_N")

def data_sinan(nome):
    return F.coalesce(*[F.to_date(F.try_to_timestamp(codigo(nome), F.lit(formato)))
                        for formato in ("yyyy-MM-dd", "yyyyMMdd")])

def categoria(nome, rotulos, ignorados):
    valor = codigo(nome)
    mapa = F.create_map(*[F.lit(item) for par in rotulos.items() for item in par])
    return (F.when(valor.isNull(), "Não preenchido").when(valor.isin(*ignorados), "Ignorado")
            .otherwise(F.coalesce(mapa[valor], F.lit("Código fora do domínio"))))

def resultado_laboratorial():
    exames = F.array(*[F.coalesce(codigo(c), F.lit("")) for c in EXAMES])
    positivo, negativo = F.array_contains(exames, "1"), F.array_contains(exames, "2")
    return (F.when(~F.coalesce(codigo("ID_AGRAVO").isin("A90", "A91"), F.lit(False)), "Agravo não identificado como dengue")
            .when(positivo & negativo, "Discordante")
            .when(positivo, "Positivo").when(negativo, "Negativo")
            .when(F.array_contains(exames, "3"), "Inconclusivo")
            .when(F.size(F.array_except(exames, F.array(F.lit(""), F.lit("4")))) > 0, "Código fora do domínio")
            .when(F.array_contains(exames, "4"), "Não realizado").otherwise("Não preenchido"))

quadros = []
for ano in ANOS_FONTE:
    origem = f"{BRONZE}.sinan_sp_{ano}"
    if not spark.catalog.tableExists(origem):
        raise ValueError(f"Execute primeiro a Bronze: {origem}")
    bruto = ler_tabela(origem)
    if not bruto.head(1):
        raise ValueError(f"{origem}: fonte vazia; não inferir ausência de notificações")
    obrigatorias = {"ID_MN_RESI", "DT_NOTIFIC", "CLASSI_FIN", "CRITERIO", "EVOLUCAO", "ID_AGRAVO", "CS_RACA", "CS_SEXO",
                    "DT_OBITO", "DT_SIN_PRI", *EXAMES}
    if obrigatorias - set(bruto.columns):
        raise ValueError(f"{origem}: campos SINAN ausentes: {sorted(obrigatorias - set(bruto.columns))}")
    municipio = codigo("ID_MN_RESI")
    classificacao = codigo("CLASSI_FIN")
    criterio = codigo("CRITERIO")
    evolucao = codigo("EVOLUCAO")
    confirmacoes = ["1", "2"]
    classes_dengue = ["1", "2", "3", "4"] if ano < 2014 else ["10", "11", "12"]
    classes_graves = ["2", "3", "4"] if ano < 2014 else ["11", "12"]
    quadro = bruto.select(
        F.lit(ano).alias("ano"), municipio.alias("codigo_original"),
        F.col("DT_NOTIFIC").cast("string").alias("data_original"),
        classificacao.alias("classificacao_original"),
        criterio.alias("criterio_original"), evolucao.alias("evolucao_original"),
        F.when(municipio.rlike(r"^\d{7}$"), F.substring(municipio, 1, 6))
        .when(municipio.rlike(r"^\d{6}$"), municipio).alias("codigo_municipio"),
        data_sinan("DT_NOTIFIC").alias("data_notificacao"),
        F.datediff(data_sinan("DT_OBITO"), data_sinan("DT_SIN_PRI")).alias("dias_sintomas_obito"),
        resultado_laboratorial().alias("resultado_lab"),
        categoria("CS_RACA", {"1": "Branca", "2": "Preta", "3": "Amarela", "4": "Parda", "5": "Indígena"},
                  ["9"]).alias("raca_cor"),
        categoria("CS_SEXO", {"M": "Masculino", "F": "Feminino"}, ["I"]).alias("sexo"),
        (classificacao.isin(classes_dengue) & criterio.isin(confirmacoes)).alias("caso_confirmado"),
        (classificacao.isin(classes_graves) & criterio.isin(confirmacoes)).alias("caso_grave"),
        (classificacao.isin(classes_dengue) & criterio.isin(confirmacoes)
         & F.when(evolucao.isin("1", "2", "3"), evolucao == "2")).alias("obito_dengue"),
        evolucao.isin("1", "2", "3").alias("evolucao_conhecida"),
    )
    if ano not in ANOS:
        quadro = quadro.filter(F.year("data_notificacao").isin(*ANOS))
    quadros.append(quadro)

registros = quadros[0]
for quadro in quadros[1:]:
    registros = registros.unionByName(quadro)
registros = registros.withColumn("ano_grade", F.when(F.col("ano").isin(*ANOS), F.col("ano"))
                                 .otherwise(F.year("data_notificacao")))
com_grade = registros.join(
    grade.withColumnRenamed("ano", "ano_grade").withColumn("codigo_valido", F.lit(True)), ["ano_grade", "codigo_municipio"], "left"
)
auditoria = (
    com_grade.withColumn(
        "motivo",
        F.when(F.col("codigo_valido").isNull(), "codigo_fora_da_grade")
        .when(F.col("data_notificacao").isNull(), "data_invalida")
        .when(F.year("data_notificacao") != F.col("ano"), "data_fora_do_ano"),
    )
    .filter(F.col("motivo").isNotNull())
    .groupBy("ano", "motivo", "codigo_original", "data_original")
    .count().withColumnRenamed("count", "registros")
)
validos = com_grade.filter(F.col("codigo_valido").isNotNull())
flags = {"casos_confirmados": "caso_confirmado", "casos_graves": "caso_grave", "obitos_dengue": "obito_dengue"}
metricas = [F.count("*").alias("notificacoes"),
            F.count(F.when(F.col("caso_confirmado") & F.col("evolucao_conhecida"), 1))
             .alias("confirmados_com_evolucao_conhecida")]
for nome, flag in flags.items():
    metricas.extend((F.count(F.when(F.col(flag), 1)).alias(nome),
                     F.count(F.when(F.col(flag).isNull(), 1)).alias(f"{nome}_desconhecidos")))
auditoria_desfechos = validos.groupBy(
    "ano", "classificacao_original", "criterio_original", "evolucao_original"
).agg(*metricas)
municipal = validos.filter(F.col("ano").isin(*ANOS)).groupBy("ano", "codigo_municipio").agg(*metricas)
mensal = (
    validos.withColumn("ano_calendario_notificacao", F.year("data_notificacao"))
    .withColumn("mes", F.month("data_notificacao"))
    .groupBy("ano", "ano_calendario_notificacao", "mes").agg(*metricas)
)
exigir_anos(municipal, "SINAN municipal")
meses_civis = mensal_por_calendario(mensal)
if {linha["ano"]: linha["meses"] for linha in meses_civis.groupBy("ano").agg(
    F.countDistinct("mes").alias("meses")
).collect()} != {2010: 12, 2022: 12}:
    raise ValueError("SINAN: esperados 12 meses com notificações em cada ano")
for metrica in CONTAGENS:
    anuais = {linha["ano"]: linha["total"] for linha in municipal.groupBy("ano").agg(
        F.sum(metrica).alias("total")).collect()}
    mensais = {linha["ano"]: linha["total"] for linha in mensal.filter(F.col("ano").isin(*ANOS)).groupBy("ano").agg(
        F.sum(metrica).alias("total")).collect()}
    if anuais != mensais:
        raise ValueError(f"SINAN: {metrica} não reconcilia entre ano-fonte e mês: {anuais} != {mensais}")
if municipal.filter((F.col("casos_graves") > F.col("casos_confirmados"))
                    | (F.col("obitos_dengue") > F.col("casos_confirmados"))).head(1):
    raise ValueError("SINAN: grave ou óbito excede casos confirmados")

display(com_grade.groupBy("ano").agg(
    F.count("*").alias("notificacoes_no_recorte"),
    F.count("codigo_valido").alias("notificacoes_com_municipio_valido"),
    F.countDistinct(F.when(F.col("codigo_valido"), F.col("codigo_municipio"))).alias("municipios_validos"),
))
display(auditoria.orderBy("ano", "motivo", "codigo_original"))
display(auditoria_desfechos.orderBy(
    "ano", "classificacao_original", "criterio_original", "evolucao_original"
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Estratificação dos residentes de SP com exame negativo
# MAGIC A unidade é uma ficha. IgM, NS1, RT-PCR e isolamento viral usam 1 para positivo e 2 para negativo.
# MAGIC A coorte negativa exige ao menos um resultado negativo e nenhum positivo. Resultados discordantes,
# MAGIC inconclusivos, ausentes e exames não realizados ficam identificados na auditoria. Os percentuais
# MAGIC abaixo têm como denominador todas as notificações vinculadas com exame negativo do mesmo ano civil.

# COMMAND ----------

civis = (validos.withColumn("ano_civil", F.year("data_notificacao")).withColumn("mes", F.month("data_notificacao"))
         .filter(F.col("ano_civil").isin(*ANOS)))
auditoria_lab = civis.groupBy(F.col("ano_civil").alias("ano"), "resultado_lab").count()
perfil = (civis.filter(F.col("resultado_lab") == "Negativo")
          .groupBy(F.col("ano_civil").alias("ano"), "raca_cor", "sexo").count())
total_negativos = auditoria_lab.filter(F.col("resultado_lab") == "Negativo").select("ano", F.col("count").alias("negativos"))
perfil = (perfil.join(total_negativos, "ano").withColumn("percentual", 100 * F.col("count") / F.col("negativos")))
display(auditoria_lab.orderBy("ano", "resultado_lab"))
display(perfil.orderBy("ano", "raca_cor", "sexo"))
for campo in ("raca_cor", "sexo"):
    categoria_preenchimento = F.when(F.col(campo).isin("Ignorado", "Não preenchido", "Código fora do domínio"),
                                     F.col(campo)).otherwise(F.lit("Preenchido"))
    display(perfil.groupBy("ano", categoria_preenchimento.alias("preenchimento")).agg(
        F.sum("count").alias("registros"), F.sum("percentual").alias("percentual")
    ).withColumn("campo", F.lit(campo)).orderBy("ano", "preenchimento"))

laboratorio = (civis.groupBy(F.col("ano_civil").alias("ano"), "mes", "codigo_municipio")
               .agg(F.count("*").alias("notificacoes"),
                    F.count_if(F.col("resultado_lab") == "Positivo").alias("positivos"),
                    F.count_if(F.col("resultado_lab") == "Negativo").alias("negativos")))
grade_mensal = grade.withColumn("mes", F.explode(F.sequence(F.lit(1), F.lit(12))))
laboratorio = grade_mensal.join(laboratorio, ["ano", "codigo_municipio", "mes"], "left").fillna(
    0, subset=["notificacoes", "positivos", "negativos"])
totais_lab = laboratorio.groupBy("ano", "mes").agg(F.sum("notificacoes").alias("total_lab"))
if (laboratorio.filter(F.col("positivos") + F.col("negativos") > F.col("notificacoes")).head(1)
        or totais_lab.join(meses_civis, ["ano", "mes"], "full")
        .filter(~F.col("total_lab").eqNullSafe(F.col("notificacoes"))).head(1)):
    raise ValueError("A grade municipal laboratorial deve reconciliar com as notificações civis")
obitos = validos.filter(F.col("ano").isin(*ANOS) & F.col("obito_dengue"))
intervalos = obitos.groupBy("ano").agg(
    F.count("*").alias("obitos"), F.count_if(F.col("dias_sintomas_obito") < 0).alias("datas_invertidas"),
    F.count_if(F.col("dias_sintomas_obito").isNull()).alias("datas_ausentes"),
    F.count_if(F.col("dias_sintomas_obito") >= 0).alias("intervalos_validos"),
    F.percentile_approx(F.when(F.col("dias_sintomas_obito") >= 0, F.col("dias_sintomas_obito")),
                        [0.25, 0.5, 0.75]).alias("dias_sintomas_obito_quartis"))
display(intervalos.orderBy("ano"))

saidas = {
    "sinan_municipio_ano_sp": municipal,
    "sinan_laboratorio_mes_sp": laboratorio,
    "sinan_auditoria_laboratorio_sp": auditoria_lab,
    "sinan_negativos_perfil_sp": perfil,
    "sinan_intervalos_obito_sp": intervalos,
    "sinan_sp_mes": mensal,
    "sinan_auditoria_sp": auditoria,
    "sinan_desfechos_auditoria_sp": auditoria_desfechos,
}
publicar({f"{SILVER}.{nome}": quadro for nome, quadro in saidas.items()}, overwriteSchema="true")
