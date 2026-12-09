# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Risco municipal de notificação e positividade laboratorial em SP
# MAGIC Os modelos estimam, para o mês seguinte, a taxa de notificações por 100 mil residentes
# MAGIC e a probabilidade de um resultado positivo entre fichas com exame conclusivo.
# MAGIC O modelo de notificações usa a série de notificações, a sazonalidade e a população como exposição.
# MAGIC O modelo de positividade inclui também a capacidade assistencial do CNES de janeiro.
# MAGIC O ajuste usa fevereiro–dezembro de 2010. Fevereiro–junho de 2022 calibra as faixas por porte.
# MAGIC Julho–dezembro de 2022 fica reservado para avaliar as previsões e a referência simples.
# MAGIC São previsões retrospectivas com a base consolidada. Mudanças na vigilância e atrasos
# MAGIC de notificação afetam a aplicação prospectiva. O resultado laboratorial descreve os testados.

# COMMAND ----------

# MAGIC %pip install scipy==1.18.1 scikit-learn==1.9.1 plotly==7.0.0 -q

# COMMAND ----------

# MAGIC %run ./setup_pipeline

# COMMAND ----------

# MAGIC %run ./indicadores_sp

# COMMAND ----------

# MAGIC %run ./modelos_municipais

# COMMAND ----------

for parametro in ("execucao_id", "versao_codigo"):
    dbutils.widgets.text(parametro, "")
iniciar_execucao(dbutils.widgets.get("execucao_id"), dbutils.widgets.get("versao_codigo"))
import json
from urllib.request import urlopen
import plotly.graph_objects as go
from plotly.subplots import make_subplots

prefixo = "dengue_sus.silver."
municipal = ler_tabela(prefixo + "dengue_sidra_municipio_ano_sp").toPandas()
infra = ler_tabela(prefixo + "infraestrutura_sp").toPandas()
lab = ler_tabela(prefixo + "sinan_laboratorio_mes_sp").toPandas()
dados = preparar_modelos(lab, integrar_capacidade(municipal, infra))
previsao, desempenho, coeficientes = avaliar_modelos(dados)
display(desempenho)
for linha in desempenho.loc[desempenho.porte == "Todos"].itertuples():
    if linha.alvo == "positividade" and linha.brier >= linha.brier_base:
        print("Positividade: a referência constante teve erro de Brier igual ou menor no teste. "
              "O mapa descreve o desempenho experimental e requer nova validação para uso prospectivo.")
display(coeficientes)
display(previsao[["codigo_municipio", "municipio", "ano", "mes", "testados", "taxa_prevista",
                  "taxa_inferior", "taxa_superior", "prob_positiva", "positividade_inferior", "positividade_superior"]])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mapa da previsão e da incerteza
# MAGIC A largura da faixa de previsão mede o erro observado durante a calibração no mesmo porte.
# MAGIC A tabela acima informa a cobertura realmente obtida no semestre de teste. Dependência espacial,
# MAGIC mudança de período e seleção de testados podem afastar essa cobertura dos 90% nominais.

# COMMAND ----------

dbutils.widgets.dropdown("mes_mapa", "12", [str(m) for m in range(7, 13)])
mes_mapa = int(dbutils.widgets.get("mes_mapa"))
mapa = previsao.loc[previsao.mes == mes_mapa].copy()
url_malha = ("https://servicodados.ibge.gov.br/api/v3/malhas/estados/35"
             "?formato=application%2Fvnd.geo%2Bjson&qualidade=minima&intrarregiao=municipio&periodo=2022")
with urlopen(url_malha, timeout=90) as resposta:
    malha = json.load(resposta)
for f in malha["features"]:
    f["id"] = str(f["properties"]["codarea"])[:6]
if len(malha["features"]) != len(mapa) or {f["id"] for f in malha["features"]} != set(mapa.codigo_municipio):
    raise ValueError("A malha deve cobrir exatamente os municípios da previsão")
figuras_risco = {}
for alvo, campo, titulo, unidade, fator in [
    ("taxa", "taxa_prevista", "Notificações", "por 100 mil", 1),
    ("positividade", "prob_positiva", "Positividade entre testados", "%", 100),
]:
    inferior, superior = fator * mapa[alvo + "_inferior"], fator * mapa[alvo + "_superior"]
    fig = make_subplots(rows=1, cols=2, specs=[[{"type": "choropleth"}] * 2],
                        subplot_titles=[f"Previsão ({unidade})", "Largura da faixa de previsão"])
    for i, valores in enumerate([fator * mapa[campo], superior - inferior], 1):
        fig.add_trace(go.Choropleth(geojson=malha, locations=mapa.codigo_municipio, z=valores,
                      text=mapa.municipio, customdata=np.column_stack([inferior, superior, mapa.testados]),
                      marker_line_width=0.15, colorscale="Viridis" if i == 1 else "Oranges",
                      colorbar=dict(x=0.45 if i == 1 else 1.01, len=0.65),
                      hovertemplate="%{text}<br>Valor: %{z:.2f}<br>Faixa: %{customdata[0]:.2f} a %{customdata[1]:.2f}"
                                    "<br>Fichas testadas no mês: %{customdata[2]}<extra></extra>"), row=1, col=i)
    fig.update_geos(fitbounds="locations", visible=False)
    cobertura = desempenho.loc[(desempenho.alvo == alvo) & (desempenho.porte == "Todos"), "cobertura_intervalo_90"].item()
    fig.update_layout(title=f"{titulo} em SP · {mes_mapa:02d}/2022 · cobertura no teste: {cobertura:.1%}", height=500)
    figuras_risco[alvo] = fig
    displayHTML(fig.to_html(full_html=False, include_plotlyjs=True))
validar_leituras()

# COMMAND ----------

dbutils.widgets.text("destino_risco", "")
destino_risco = dbutils.widgets.get("destino_risco").strip()
if destino_risco:
    destino = Path(destino_risco)
    if len(destino.parts) < 5 or destino.parts[:2] != ("/", "Volumes") or ".." in destino.parts:
        raise ValueError("Escolha uma pasta dentro de um Volume")
    pasta = destino / f"risco_sp_{uuid4().hex}"
    pasta.mkdir(parents=True)
    previsao.to_csv(pasta / "previsoes.csv", index=False)
    desempenho.to_csv(pasta / "validacao.csv", index=False)
    coeficientes.to_csv(pasta / "coeficientes.csv", index=False)
    for alvo, figura in figuras_risco.items():
        figura.write_html(pasta / f"{alvo}_2022_{mes_mapa:02d}.html")
    (pasta / "fontes.json").write_text(json.dumps({"versoes_delta": VERSOES, "fontes": FONTES_EXECUCAO},
                                                ensure_ascii=False, indent=2))
    validar_leituras()
    (pasta / "_SUCCESS").write_text(EXECUCAO)
    print(pasta)
