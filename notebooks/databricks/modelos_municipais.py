# Databricks notebook source
"""Modelos retrospectivos com previsão de um mês e validação fora do período de ajuste."""
import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression, PoissonRegressor
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import roc_auc_score

CHAVE_MES = ["ano", "codigo_municipio", "mes"]
VAR_NOTIFICACOES = ["log_taxa_anterior", "seno_mes", "cosseno_mes"]
VAR_LAB = [*VAR_NOTIFICACOES, "estabelecimentos_10k", "leitos_sus_10k"]


def preparar_modelos(lab, painel):
    if (lab.duplicated(CHAVE_MES).any() or not lab.mes.isin(range(1, 13)).all()
            or not lab.groupby(CHAVE_MES[:2]).size().eq(12).all()):
        raise ValueError("A previsão exige 12 meses únicos por município e ano")
    contagens = lab[["notificacoes", "positivos", "negativos"]]
    if (contagens.isna().any().any() or (contagens < 0).any().any()
            or (lab.positivos + lab.negativos > lab.notificacoes).any()):
        raise ValueError("Contagens laboratoriais incompatíveis")
    covariaveis = ["populacao", "municipio", "porte", "estabelecimentos_10k", "leitos_sus_10k"]
    dados = lab.merge(painel[CHAVE_MES[:2] + covariaveis], on=CHAVE_MES[:2], how="outer",
                      validate="many_to_one", indicator=True).sort_values(CHAVE_MES).reset_index(drop=True)
    if not dados["_merge"].eq("both").all() or not dados.populacao.gt(0).all():
        raise ValueError("A grade epidemiológica deve coincidir com a grade populacional")
    dados["taxa_obs"] = 100000 * dados.notificacoes / dados.populacao
    dados["taxa_anterior"] = dados.groupby(CHAVE_MES[:2]).taxa_obs.shift(1)
    dados["log_taxa_anterior"] = np.log1p(dados.taxa_anterior)
    dados["seno_mes"] = np.sin(2 * np.pi * dados.mes / 12)
    dados["cosseno_mes"] = np.cos(2 * np.pi * dados.mes / 12)
    dados["testados"] = dados.positivos + dados.negativos
    dados["proporcao_obs"] = dados.positivos / dados.testados.where(dados.testados > 0)
    return dados.loc[dados.mes > 1].copy()


def previsoes(dados):
    treino = dados.loc[dados.ano == 2010]
    futuro = dados.loc[dados.ano == 2022].copy()
    coeficientes = []
    escala = StandardScaler()
    modelo = PoissonRegressor(alpha=0.1, max_iter=500)
    modelo.fit(escala.fit_transform(treino[VAR_NOTIFICACOES]), treino.taxa_obs, sample_weight=treino.populacao)
    futuro["taxa_prevista"] = modelo.predict(escala.transform(futuro[VAR_NOTIFICACOES]))
    futuro["notificacoes_previstas"] = futuro.taxa_prevista * futuro.populacao / 100000
    coeficientes.extend(zip(["Notificações"] * len(VAR_NOTIFICACOES), VAR_NOTIFICACOES, modelo.coef_))

    # Uma linha positiva e outra negativa por município/mês, ponderadas pelas fichas observadas.
    # Essa verossimilhança é a mesma da regressão logística nos registros individuais.
    treino_lab = treino.loc[treino.testados.gt(0)].dropna(subset=VAR_LAB)
    if treino_lab.positivos.sum() == 0 or treino_lab.negativos.sum() == 0:
        raise ValueError("O modelo laboratorial exige fichas positivas e negativas no treino")
    escala_lab = StandardScaler().fit(treino_lab[VAR_LAB], sample_weight=treino_lab.testados)
    x = escala_lab.transform(treino_lab[VAR_LAB])
    pesos = np.r_[treino_lab.positivos, treino_lab.negativos]
    y = np.repeat([1, 0], len(x))
    logit = LogisticRegression(max_iter=500)
    logit.fit(np.vstack([x, x])[pesos > 0], y[pesos > 0], sample_weight=pesos[pesos > 0])
    completos = futuro[VAR_LAB].notna().all(axis=1)
    futuro["prob_positiva"] = np.nan
    futuro.loc[completos, "prob_positiva"] = logit.predict_proba(escala_lab.transform(futuro.loc[completos, VAR_LAB]))[:, 1]
    coeficientes.extend(zip(["Positividade"] * len(VAR_LAB), VAR_LAB, logit.coef_[0]))
    futuro["prob_base"] = treino_lab.positivos.sum() / treino_lab.testados.sum()
    return futuro, pd.DataFrame(coeficientes, columns=["modelo", "variavel", "coef_por_desvio_padrao"])


def intervalo_empirico(calibracao, teste, observado, previsto, maximo=None):
    # Quantil conformal finito. Apenas resíduos do período reservado à calibração.
    erros = calibracao.assign(erro=(calibracao[observado] - calibracao[previsto]).abs()).dropna(subset=["erro"])
    amplitude = pd.Series(np.nan, index=teste.index)
    for porte, grupo in erros.groupby("porte", observed=True):
        n = len(grupo)
        if n >= 20:
            ordem = min(n, int(np.ceil((n + 1) * 0.90)))
            amplitude.loc[teste.porte == porte] = np.partition(grupo.erro.to_numpy(), ordem - 1)[ordem - 1]
    return (teste[previsto] - amplitude).clip(lower=0), (teste[previsto] + amplitude).clip(upper=maximo)


def avaliar_modelos(dados):
    futuro, coef = previsoes(dados)
    calibracao = futuro.loc[futuro.mes <= 6]
    teste = futuro.loc[futuro.mes > 6].copy()
    metricas = []
    for alvo, obs, pred, limite in [("taxa", "taxa_obs", "taxa_prevista", None),
                                     ("positividade", "proporcao_obs", "prob_positiva", 1)]:
        lo, hi = intervalo_empirico(calibracao, teste, obs, pred, limite)
        teste[f"{alvo}_inferior"], teste[f"{alvo}_superior"] = lo, hi
        for porte, fatia in [("Todos", teste), *teste.groupby("porte", observed=True)]:
            validos = fatia.dropna(subset=[obs, pred])
            if validos.empty:
                continue
            com_faixa = validos.dropna(subset=[f"{alvo}_inferior", f"{alvo}_superior"])
            linha = {"alvo": alvo, "porte": porte, "municipios_meses": len(validos),
                     "municipios_meses_com_intervalo": len(com_faixa),
                     "largura_mediana_intervalo": (com_faixa[f"{alvo}_superior"] - com_faixa[f"{alvo}_inferior"]).median(),
                     "cobertura_intervalo_90": com_faixa[obs].between(com_faixa[f"{alvo}_inferior"],
                                                                       com_faixa[f"{alvo}_superior"]).mean()}
            if alvo == "taxa":
                linha["mae_taxa_100k"] = (validos[obs] - validos[pred]).abs().mean()
                linha["mae_base_mes_anterior_100k"] = (validos[obs] - validos.taxa_anterior).abs().mean()
            else:
                n = validos.testados.sum()
                linha["fichas_testadas"] = n
                for nome, p in [("brier", validos[pred]), ("brier_base", validos.prob_base)]:
                    linha[nome] = (validos.positivos * (1 - p)**2 + validos.negativos * p**2).sum() / n
                if validos.positivos.sum() and validos.negativos.sum():
                    linha["auc"] = roc_auc_score(np.repeat([1, 0], len(validos)), np.tile(validos[pred], 2),
                                                 sample_weight=np.r_[validos.positivos, validos.negativos])
            metricas.append(linha)
    return teste, pd.DataFrame(metricas), coef
