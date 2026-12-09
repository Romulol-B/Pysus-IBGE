# Databricks notebook source
"""Medidas descritivas comuns aos relatórios Gold. Cada linha representa um par observado."""
import numpy as np
import pandas as pd
from scipy.stats import ks_2samp
from sklearn.metrics import mutual_info_score


def medidas_pareadas(x, y):
    pares = pd.concat([x.rename("x"), y.rename("y")], axis=1).replace([np.inf, -np.inf], np.nan).dropna()
    n = len(pares)
    resultado = dict(n=n, pearson=np.nan, spearman=np.nan, covariancia=np.nan,
                     informacao_mutua_nats=np.nan, ks_d=np.nan, ks_n_baixo=0, ks_n_alto=0)
    if n < 10 or pares.x.nunique() < 2 or pares.y.nunique() < 2:
        return resultado
    resultado.update(pearson=pares.x.corr(pares.y), spearman=pares.x.corr(pares.y, method="spearman"),
                     covariancia=pares.x.cov(pares.y))
    # Classes por quantis, sem separar valores empatados. No máximo dez classes.
    classes = max(2, min(10, int(np.sqrt(n / 5))))
    grupos = [v.rank(method="dense").astype(int) if v.nunique() <= classes else pd.qcut(v, classes, labels=False, duplicates="drop")
              for v in (pares.x, pares.y)]
    if all(g.nunique() > 1 for g in grupos):
        resultado["informacao_mutua_nats"] = mutual_info_score(*grupos)
    baixo = pares.x <= pares.x.median()
    resultado.update(ks_n_baixo=int(baixo.sum()), ks_n_alto=int((~baixo).sum()))
    if min(resultado["ks_n_baixo"], resultado["ks_n_alto"]) >= 3:
        resultado["ks_d"] = ks_2samp(pares.y[baixo], pares.y[~baixo]).statistic
    return resultado


def tabela_associacoes(dados, variaveis, desfechos, chaves):
    linhas = []
    for grupo, quadro in dados.groupby(chaves, observed=True, dropna=False):
        valores = grupo if isinstance(grupo, tuple) else (grupo,)
        for variavel in variaveis:
            for desfecho in desfechos:
                linhas.append({**dict(zip(chaves, valores)), "variavel": variavel, "desfecho": desfecho,
                               **medidas_pareadas(quadro[variavel], quadro[desfecho])})
    return pd.DataFrame(linhas)


def integrar_capacidade(municipal, infraestrutura):
    chaves = ["ano", "codigo_municipio"]
    painel = municipal.merge(infraestrutura, on=chaves, validate="one_to_one", how="outer", indicator=True)
    if not painel["_merge"].eq("both").all() or not painel.populacao.gt(0).all():
        raise ValueError("CNES e Silver devem cobrir a mesma grade municipal dos dois Censos")
    painel = painel.drop(columns="_merge")
    painel["tipo_regic"] = np.select(
        [painel.nucleo_regic.isna(), painel.codigo_municipio.eq(painel.nucleo_regic)],
        ["Fora de arranjo", "Núcleo operacional"], default="Outro município do arranjo")
    painel["porte"] = pd.cut(painel.populacao, [0, 20000, 100000, np.inf], right=False,
                             labels=["Até 19.999", "20.000–99.999", "100.000 ou mais"])
    painel["faixa_agua"] = painel.groupby("ano").agua_pct.transform(
        lambda x: pd.qcut(x, 5, labels=False, duplicates="drop") + 1)
    for campo in ("estabelecimentos", "unidades_com_leito", "leitos_sus", "leitos_existentes",
                  "equipamentos_em_uso", "servicos_classes_por_unidade"):
        painel[campo + "_10k"] = 10000 * painel[campo] / painel.populacao
    painel["notificacoes_por_estabelecimento"] = painel.notificacoes / painel.estabelecimentos.where(painel.estabelecimentos > 0)
    painel["confirmados_por_100_notificacoes"] = 100 * painel.casos_confirmados / painel.notificacoes.where(painel.notificacoes > 0)
    return painel


def representatividade(painel, estrato):
    base = painel.groupby(["ano", estrato], observed=True, dropna=False)
    resumo = base.agg(municipios=("codigo_municipio", "size"), populacao=("populacao", "sum"),
                      notificacoes=("notificacoes", "sum"), confirmados=("casos_confirmados", "sum"),
                      estabelecimentos=("estabelecimentos", lambda x: x.sum(min_count=1)),
                      municipios_com_cnes=("estabelecimentos", "count")).reset_index()
    for c in ("municipios", "populacao", "notificacoes"):
        resumo[f"participacao_{c}_pct"] = 100 * resumo[c] / resumo.groupby("ano")[c].transform("sum")
    resumo["notificacoes_100k"] = 100000 * resumo.notificacoes / resumo.populacao
    resumo["confirmados_100k"] = 100000 * resumo.confirmados / resumo.populacao
    cobertura_completa = resumo.municipios_com_cnes.eq(resumo.municipios) & resumo.estabelecimentos.gt(0)
    resumo["notificacoes_por_estabelecimento"] = resumo.notificacoes / resumo.estabelecimentos.where(cobertura_completa)
    return resumo
