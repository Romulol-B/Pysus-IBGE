import hashlib
import json
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl

from notebooks.databricks.indicadores_sp import medidas_pareadas
from notebooks.databricks.modelos_municipais import intervalo_empirico, preparar_modelos
from utils.analysis_pipeline import PROJECT_ROOT, scan_sinan
from utils.climate_integration import chuva_antecedente_por_uf


class OrientacoesSPTest(unittest.TestCase):
    def test_negativo_exige_exame_explicito_e_sem_contradicao(self):
        with tempfile.TemporaryDirectory() as tmp:
            dados = pl.DataFrame({
                "DT_NOTIFIC": ["2022-01-01"] * 7, "NU_ANO": ["2022"] * 7, "ID_MUNICIP": ["355030"] * 7,
                "ID_MN_RESI": ["355030"] * 7, "CLASSI_FIN": ["5"] * 7,
                "ID_AGRAVO": ["A90"] * 6 + ["A92"], "RESUL_SORO": ["2", "2", "3", "4", None, "1", "2"],
                "RESUL_NS1": ["4", "1", None, None, None, None, None]})
            dados.write_parquet(Path(tmp) / "DENGBR22.parquet")
            perfil = scan_sinan(Path(tmp)).select("exame_negativo").collect().to_series()
            self.assertEqual(perfil.to_list(), [True, False, False, False, False, False, False])

    def test_medidas_pares_finitos_empates_e_constantes(self):
        x = pd.Series([0] * 15 + [1] * 5 + [np.inf])
        y = pd.Series([2] * 15 + [4] * 5 + [0])
        resultado = medidas_pareadas(x, y)
        self.assertEqual(resultado["n"], 20)
        self.assertAlmostEqual(resultado["pearson"], 1)
        self.assertAlmostEqual(resultado["spearman"], 1)
        self.assertAlmostEqual(resultado["covariancia"], x.iloc[:20].cov(y.iloc[:20]))
        self.assertGreater(resultado["informacao_mutua_nats"], 0)
        self.assertEqual((resultado["ks_d"], resultado["ks_n_baixo"], resultado["ks_n_alto"]), (1, 15, 5))
        self.assertTrue(np.isnan(medidas_pareadas(x, pd.Series([2] * 21))["pearson"]))

    def test_mensal_nao_carrega_dezembro_entre_anos_ou_municipios(self):
        linhas = [(a, "355030", m, m, int(m == 2), 0) for a in [2010, 2022] for m in range(1, 13)]
        lab = pd.DataFrame(linhas, columns=["ano", "codigo_municipio", "mes", "notificacoes", "positivos", "negativos"])
        painel = pd.DataFrame({"ano": [2010, 2022], "codigo_municipio": ["355030"] * 2,
                               "municipio": ["São Paulo"] * 2, "populacao": [100000, 200000],
                               "porte": ["Grande"] * 2, "estabelecimentos_10k": [10, 20], "leitos_sus_10k": [4, 5]})
        dados = preparar_modelos(lab.sample(frac=1, random_state=42), painel)
        self.assertEqual(list(dados.loc[dados.mes == 2, "taxa_anterior"]), [1, 0.5])
        self.assertTrue(dados.loc[dados.testados == 0, "proporcao_obs"].isna().all())
        with self.assertRaises(ValueError):
            preparar_modelos(lab.iloc[1:], painel)

    def test_intervalos_se_baseiam_so_na_calibracao_do_mesmo_porte(self):
        calib = pd.DataFrame({"porte": ["P"] * 25 + ["G"] * 4, "obs": [0.8] * 29, "prev": [0.6] * 29})
        teste = pd.DataFrame({"porte": ["P", "G"], "obs": [0.99, 0.1], "prev": [0.9, 0.3]})
        inferior, superior = intervalo_empirico(calib, teste, "obs", "prev", 1)
        self.assertAlmostEqual(inferior[0], 0.7)
        self.assertEqual(superior[0], 1)
        self.assertTrue(np.isnan(superior[1]))

    def test_cnes_publicado_cobre_grade_e_confere_com_manifesto(self):
        path = PROJECT_ROOT / "referencias/cnes/infraestrutura_sp.csv"
        meta = json.loads(path.with_suffix(".json").read_text())
        self.assertEqual(meta["sha256"], hashlib.sha256(path.read_bytes()).hexdigest())
        painel = pd.read_csv(path)
        self.assertEqual(painel.groupby("ano").codigo_municipio.nunique().to_dict(), {2010: 645, 2022: 645})
        self.assertFalse(painel.duplicated(["ano", "codigo_municipio"]).any())
        self.assertTrue((painel.leitos_sus <= painel.leitos_existentes).all())

    def test_janelas_de_chuva_nao_atravessam_lacunas(self):
        dias = [date(2010, 1, 1) + timedelta(days=i) for i in range(100)]
        colunas = {prefixo + c: [1.0] * 100 for prefixo in ("", "fixo_")
                   for c in ("precip_media_mm", "temp_media_c", "umidade_media_pct")}
        quadro = pl.DataFrame({"UF": ["SP"] * 100, "DATA": dias, "notificacoes_dengue": range(100), **colunas})
        resumo = chuva_antecedente_por_uf(quadro)
        self.assertEqual(resumo["dias_comuns"].to_list(), [45] * 4)
        self.assertEqual(resumo["rho_spearman"].null_count(), 4)
        with self.assertRaises(ValueError):
            chuva_antecedente_por_uf(quadro.filter(pl.col("DATA") != dias[50]))
