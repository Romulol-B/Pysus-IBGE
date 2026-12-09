# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Infraestrutura municipal de saúde de SP
# MAGIC Recursos cadastrados em janeiro do ano do Censo. A REGIC 2018 fornece
# MAGIC uma geografia fixa para descrever núcleos e demais integrantes dos arranjos.

# COMMAND ----------

# MAGIC %run ./setup_pipeline

# COMMAND ----------

for parametro in ("execucao_id", "versao_codigo"):
    dbutils.widgets.text(parametro, "")
iniciar_execucao(dbutils.widgets.get("execucao_id"), dbutils.widgets.get("versao_codigo"))
pasta = Path("/Volumes/dengue_sus/landing/cnes")
arquivo = pasta / "infraestrutura_sp.csv"
meta = json.loads((pasta / "infraestrutura_sp.json").read_text())
registrar_arquivo(str(pasta / "infraestrutura_sp.json"))
registrar_arquivo(str(arquivo), meta)
recursos = ["estabelecimentos", "leitos_existentes", "leitos_sus", "unidades_com_leito",
            "equipamentos_em_uso", "servicos_classes_por_unidade"]
schema = ("codigo_municipio STRING, ano INT, " + ", ".join(f"{r} BIGINT" for r in recursos)
          + ", nucleo_regic STRING, arranjo_regic STRING")
infra = (spark.read.option("header", True).option("enforceSchema", False).option("mode", "FAILFAST")
         .schema(schema).csv(str(arquivo)))
exigir_chave(infra, ["ano", "codigo_municipio"], "CNES/REGIC")
exigir_anos(infra, "CNES/REGIC", 645)
if (infra.count() != meta["linhas"] or infra.filter(
        ~F.col("codigo_municipio").rlike("^35[0-9]{4}$") |
        F.expr(" OR ".join(f"{r} < 0" for r in recursos)) |
        (F.col("leitos_sus") > F.col("leitos_existentes"))).head(1)):
    raise ValueError("Arquivo de infraestrutura inconsistente")
publicar({"dengue_sus.silver.infraestrutura_sp": infra}, overwriteSchema="true")
