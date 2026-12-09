"""Análise espacial municipal de dengue e saneamento com o ecossistema PySAL.

O módulo prepara a malha municipal, constrói pesos espaciais KNN e calcula
Moran global, Moran bivariado e LISA. As funções de visualização são usadas no
notebook ``analise_espacial_pysal.ipynb`` e também podem ser executadas pela
linha de comando para regenerar figuras e tabelas de auditoria.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import geopandas as gpd
import httpx
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from esda import Moran, Moran_BV, Moran_Local, Moran_Rate, Moran_Local_Rate
from libpysal.weights import KNN, W
from matplotlib.lines import Line2D
from splot.esda import plot_moran, plot_moran_bv


if __package__:
    from .analysis_pipeline import PROJECT_ROOT, PROCESSED_DIR
else:
    from analysis_pipeline import PROJECT_ROOT, PROCESSED_DIR

DEFAULT_DATA_PATH = PROCESSED_DIR / "sinan_saneamento_2022.parquet"
DEFAULT_BOUNDARY_PATH = PROCESSED_DIR / "ibge_municipios_2022_min.geojson"
DEFAULT_FIGURE_DIR = PROJECT_ROOT / "figuras/analise_espacial"
DEFAULT_RESULT_DIR = PROCESSED_DIR / "analise_espacial"
BOUNDARY_URL = (
    "https://servicodados.ibge.gov.br/api/v3/malhas/paises/BR"
    "?formato=application%2Fvnd.geo%2Bjson"
    "&qualidade=minima&intrarregiao=municipio&periodo=2022"
)

ANALYSIS_VARIABLES = {
    "taxa_confirmados_100k": "Casos confirmados de dengue por 100 mil habitantes",
    "pct_agua_rede_geral_principal": "Domicílios com rede geral como principal abastecimento (%)",
    "pct_esgoto_rede_geral_ou_pluvial": "Domicílios com esgoto em rede geral ou pluvial (%)",
    "pct_lixo_coletado_domicilio": "Domicílios com lixo coletado no domicílio (%)",
}

NOTIFICATION_FLAG = "tem_notificacao_registrada"
NOTIFICATION_STATUS = "situacao_registro_sinan"
NOTIFICATION_LABELS = {
    True: "Com notificação registrada",
    False: "Sem notificação registrada",
}

SANITATION_VARIABLES = {
    key: label
    for key, label in ANALYSIS_VARIABLES.items()
    if key != "taxa_confirmados_100k"
}

LISA_LABELS = {
    0: "Não significativo",
    1: "Alto–Alto",
    2: "Baixo–Alto",
    3: "Baixo–Baixo",
    4: "Alto–Baixo",
}

BLUE = "#3973ac"
BLUE_DARK = "#214d74"
GOLD = "#c58a2b"
INK = "#1f2933"
NEUTRAL = "#d9dee5"
BACKGROUND = "#f7f8fa"


def ensure_boundary_cache(
    path: Path = DEFAULT_BOUNDARY_PATH,
    url: str = BOUNDARY_URL,
) -> Path:
    """Exige proveniência e integridade da malha de 2022, inclusive no cache."""
    metadata_path = path.with_suffix(path.suffix + ".metadata.json")
    if path.exists():
        if not metadata_path.exists():
            raise ValueError(f"Malha sem proveniência: {metadata_path}. Use uma extração documentada de 2022.")
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        if metadata.get("ano") != 2022 or metadata.get("sha256") != digest:
            raise ValueError("Malha incompatível com 2022 ou cache alterado.")
        return path

    path.parent.mkdir(parents=True, exist_ok=True)
    if parse_qs(urlsplit(url).query).get("periodo") != ["2022"]:
        raise ValueError("A URL da malha deve solicitar explicitamente periodo=2022.")
    with httpx.Client(timeout=180, follow_redirects=True) as client:
        response = client.get(url)
        response.raise_for_status()
        payload = response.content
    geojson = json.loads(payload)
    if not isinstance(geojson, dict) or geojson.get("type") != "FeatureCollection" or not geojson.get("features"):
        raise ValueError("IBGE retornou uma malha GeoJSON vazia ou inválida.")
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_bytes(payload)
    temporary.replace(path)
    metadata_path.write_text(json.dumps({
        "ano": 2022, "url": url, "sha256": hashlib.sha256(payload).hexdigest(),
    }, indent=2), encoding="utf-8")
    return path


def _municipality_code_column(boundaries: gpd.GeoDataFrame) -> str:
    candidates = [
        "codigo_municipio",
        "codarea",
        "CD_MUN",
        "CD_MUNICIP",
        "code_muni",
    ]
    for column in candidates:
        if column in boundaries.columns:
            return column
    raise ValueError(
        "A malha não contém uma coluna municipal reconhecida. "
        f"Colunas disponíveis: {boundaries.columns.tolist()}"
    )


def _normalize_municipality_codes(values: pd.Series) -> pd.Series:
    """Normaliza chaves IBGE de seis/sete dígitos para a chave de seis."""
    cleaned = values.astype("string").str.strip()
    numeric_code = cleaned.str.extract(r"^(\d{6,7})(?:\.0)?$", expand=False)
    return numeric_code.str.slice(0, 6)


def _require_columns(
    frame: pd.DataFrame,
    columns: set[str],
    source: str,
) -> None:
    missing = sorted(columns.difference(frame.columns))
    if missing:
        raise ValueError(f"{source}: colunas obrigatórias ausentes: {missing}")


def _validate_notification_flag(values: pd.Series) -> None:
    """Valida a flag do contrato sem deduzi-la da presença da linha."""
    non_null = values.dropna()
    boolean_values = non_null.map(lambda value: isinstance(value, (bool, np.bool_)))
    if values.isna().any() or not boolean_values.all():
        raise ValueError(
            f"{NOTIFICATION_FLAG} deve conter somente booleanos não nulos."
        )


def _percentage(numerator: int, denominator: int) -> float:
    return float(numerator / denominator * 100) if denominator else np.nan


def load_spatial_data(
    data_path: Path = DEFAULT_DATA_PATH,
    boundary_path: Path = DEFAULT_BOUNDARY_PATH,
) -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame, pd.DataFrame]:
    """Carrega, normaliza e vincula o contrato municipal à malha do IBGE.

    A situação de notificação vem exclusivamente do contrato analítico. Um
    município sem notificação registrada continua elegível para a análise
    espacial quando possui população, saneamento, taxa zero e geometria. Linhas
    com código municipal inválido são auditadas, mas não entram nos mapas.

    Retorna a malha completa, o subconjunto analítico e uma tabela de auditoria
    com as coberturas de população, saneamento e geometria.
    """
    boundary_path = ensure_boundary_cache(boundary_path)
    boundaries = gpd.read_file(boundary_path)
    code_column = _municipality_code_column(boundaries)
    boundaries = boundaries[[code_column, "geometry"]].copy()
    normalized_boundary_codes = _normalize_municipality_codes(boundaries[code_column])
    if normalized_boundary_codes.isna().any():
        raise ValueError("A malha contém códigos municipais inválidos.")
    boundaries["codigo_municipio"] = normalized_boundary_codes
    if code_column != "codigo_municipio":
        boundaries = boundaries.drop(columns=code_column)

    invalid_geometry = ~boundaries.geometry.is_valid
    if invalid_geometry.any():
        boundaries.loc[invalid_geometry, "geometry"] = boundaries.loc[
            invalid_geometry, "geometry"
        ].buffer(0)

    if boundaries["codigo_municipio"].duplicated().any():
        raise ValueError("A malha contém códigos municipais duplicados.")
    if boundaries.geometry.isna().any() or boundaries.geometry.is_empty.any():
        raise ValueError("A malha contém geometrias nulas ou vazias.")
    if not boundaries.geometry.is_valid.all():
        raise ValueError("A malha ainda contém geometrias inválidas após o reparo.")

    indicators = pd.read_parquet(data_path).copy()
    required_columns = {
        "ano",
        "codigo_municipio",
        "populacao",
        NOTIFICATION_FLAG,
        NOTIFICATION_STATUS,
        *ANALYSIS_VARIABLES,
    }
    _require_columns(indicators, required_columns, "base analítica")
    if not pd.to_numeric(indicators["ano"], errors="coerce").eq(2022).all():
        raise ValueError("A análise e a malha exigem somente observações de 2022.")
    for column in ["populacao", *ANALYSIS_VARIABLES]:
        original = indicators[column]
        numeric = pd.to_numeric(original, errors="coerce")
        invalid = original.notna() & (~np.isfinite(numeric) | numeric.lt(0))
        if column == "populacao":
            invalid |= numeric.eq(0)
        elif column in SANITATION_VARIABLES:
            invalid |= numeric.gt(100)
        if invalid.any():
            raise ValueError(f"{column}: valores não numéricos, não finitos ou fora do domínio.")
        indicators[column] = numeric

    indicators["codigo_municipio"] = _normalize_municipality_codes(
        indicators["codigo_municipio"]
    )
    invalid_code_count = int(indicators["codigo_municipio"].isna().sum())
    indicators = indicators.loc[indicators["codigo_municipio"].notna()].copy()
    if indicators["codigo_municipio"].duplicated().any():
        raise ValueError("A base analítica contém códigos municipais duplicados.")

    _validate_notification_flag(indicators[NOTIFICATION_FLAG])
    if indicators[NOTIFICATION_STATUS].isna().any():
        raise ValueError(f"{NOTIFICATION_STATUS} não pode conter valores nulos.")

    without_notification = indicators[NOTIFICATION_FLAG].eq(False)
    for count_column in ("notificacoes", "casos_confirmados"):
        if count_column not in indicators:
            continue
        counts = pd.to_numeric(indicators[count_column], errors="coerce")
        if (counts.isna() | ~np.isfinite(counts) | counts.lt(0) | counts.ne(np.floor(counts))).any():
            raise ValueError(f"{count_column} deve conter contagens inteiras não negativas.")
        indicators[count_column] = counts
        invalid_zero = without_notification & (counts.isna() | counts.ne(0))
        if invalid_zero.any():
            raise ValueError(
                f"{count_column} deve ser zero quando {NOTIFICATION_FLAG} é falso."
            )

    population = pd.to_numeric(indicators["populacao"], errors="coerce")
    if {"notificacoes", "casos_confirmados"}.issubset(indicators):
        if (indicators["casos_confirmados"] > indicators["notificacoes"]).any():
            raise ValueError("Casos confirmados excedem notificações.")
        expected_rate = indicators["casos_confirmados"] / population * 100_000
        known = population.notna()
        if not np.isclose(indicators.loc[known, "taxa_confirmados_100k"], expected_rate.loc[known]).all():
            raise ValueError("Taxa incompatível com casos confirmados/população.")
    zero_rate_expected = without_notification & population.gt(0)
    rates = pd.to_numeric(indicators["taxa_confirmados_100k"], errors="coerce")
    invalid_zero_rate = zero_rate_expected & (
        rates.isna() | ~np.isclose(rates.fillna(np.nan), 0.0)
    )
    if invalid_zero_rate.any():
        raise ValueError(
            "taxa_confirmados_100k deve ser zero para municípios sem "
            "notificação registrada e com população válida."
        )

    population_coverage = population.gt(0)
    if "correspondencia_populacao" in indicators:
        population_coverage &= indicators["correspondencia_populacao"].eq(True)

    sanitation_columns = list(SANITATION_VARIABLES)
    sanitation_coverage = indicators[sanitation_columns].notna().all(axis=1)
    if "correspondencia_sidra" in indicators:
        sanitation_coverage &= indicators["correspondencia_sidra"].eq(True)

    geometry_coverage = indicators["codigo_municipio"].isin(
        boundaries["codigo_municipio"]
    )

    full_map = boundaries.merge(
        indicators,
        on="codigo_municipio",
        how="left",
        validate="one_to_one",
        indicator="_origem_integracao",
    )
    missing_analytical_record = int(full_map["_origem_integracao"].eq("left_only").sum())
    full_map = full_map.drop(columns="_origem_integracao")

    full_population_coverage = pd.to_numeric(
        full_map["populacao"], errors="coerce"
    ).gt(0)
    if "correspondencia_populacao" in full_map:
        full_population_coverage &= full_map["correspondencia_populacao"].eq(True)
    full_sanitation_coverage = full_map[sanitation_columns].notna().all(axis=1)
    if "correspondencia_sidra" in full_map:
        full_sanitation_coverage &= full_map["correspondencia_sidra"].eq(True)
    complete_variables = full_map[list(ANALYSIS_VARIABLES)].notna().all(axis=1)
    analysis_map = full_map.loc[
        full_population_coverage & full_sanitation_coverage & complete_variables
    ].copy()
    analysis_map = analysis_map.sort_values("codigo_municipio").reset_index(drop=True)

    valid_base_count = len(indicators)
    with_notification_count = int(indicators[NOTIFICATION_FLAG].eq(True).sum())
    without_notification_count = int(indicators[NOTIFICATION_FLAG].eq(False).sum())
    population_count = int(population_coverage.sum())
    sanitation_count = int(sanitation_coverage.sum())
    geometry_count = int(geometry_coverage.sum())
    audit = pd.DataFrame(
        {
            "metrica": [
                "municipios_malha",
                "municipios_base_analitica",
                "registros_codigo_municipio_invalido",
                "municipios_com_notificacao_registrada",
                "municipios_sem_notificacao_registrada",
                "municipios_com_populacao",
                "cobertura_percentual_populacao",
                "municipios_com_saneamento",
                "cobertura_percentual_saneamento",
                "municipios_com_geometria",
                "cobertura_percentual_geometria",
                "municipios_malha_sem_base_analitica",
                "municipios_base_sem_geometria",
                "municipios_completos_analise",
                "cobertura_percentual_analise",
            ],
            "valor": [
                len(boundaries),
                valid_base_count,
                invalid_code_count,
                with_notification_count,
                without_notification_count,
                population_count,
                _percentage(population_count, valid_base_count),
                sanitation_count,
                _percentage(sanitation_count, valid_base_count),
                geometry_count,
                _percentage(geometry_count, valid_base_count),
                missing_analytical_record,
                valid_base_count - geometry_count,
                len(analysis_map),
                _percentage(len(analysis_map), len(boundaries)),
            ],
        }
    )
    return full_map, analysis_map, audit


def build_knn_weights(
    analysis_map: gpd.GeoDataFrame,
    k: int = 8,
    projected_crs: str = "EPSG:5880",
) -> W:
    """Constrói pesos KNN sobre centroides em projeção métrica para o Brasil."""
    if len(analysis_map) <= k:
        raise ValueError(f"São necessárias mais de {k} observações para KNN.")
    if not isinstance(k, int) or k < 1:
        raise ValueError("k deve ser um inteiro positivo.")

    projected = analysis_map.to_crs(projected_crs)
    centroids = projected.geometry.centroid
    coordinates = np.column_stack([centroids.x.to_numpy(), centroids.y.to_numpy()])
    identifiers = analysis_map["codigo_municipio"].astype(str).tolist()
    weights = KNN.from_array(coordinates, k=k, ids=identifiers)
    weights.transform = "R"
    return weights


def _aligned_values(
    analysis_map: gpd.GeoDataFrame,
    weights: W,
    variable: str,
) -> np.ndarray:
    indexed = analysis_map.set_index("codigo_municipio")
    values = indexed.loc[weights.id_order, variable].to_numpy(dtype=float)
    if len(values) < 4 or not np.isfinite(values).all() or np.var(values) == 0:
        raise ValueError(f"{variable}: Moran exige valores finitos e variância positiva.")
    return values


def adjust_spatial_pvalues(pvalues: np.ndarray) -> np.ndarray:
    """FDR Benjamini–Yekutieli: válido também sob dependência espacial."""
    pvalues = np.asarray(pvalues, dtype=float)
    if not np.isfinite(pvalues).all() or ((pvalues < 0) | (pvalues > 1)).any():
        raise ValueError("P-valores inválidos.")
    n = len(pvalues)
    order = np.argsort(pvalues)
    rank = np.arange(1, n + 1)
    adjusted = pvalues[order] * n * np.sum(1 / rank) / rank
    adjusted = np.minimum.accumulate(adjusted[::-1])[::-1].clip(0, 1)
    result = np.empty(n)
    result[order] = adjusted
    return result


def _validate_inference(permutations: int, alpha: float = 0.05) -> None:
    if not isinstance(permutations, int) or permutations < 1:
        raise ValueError("Permutações devem ser um inteiro positivo.")
    if not 0 < alpha < 1:
        raise ValueError("alpha deve estar entre 0 e 1.")


def calculate_global_moran(
    analysis_map: gpd.GeoDataFrame,
    weights: W,
    permutations: int = 999,
    seed: int = 42,
) -> tuple[pd.DataFrame, dict[str, Moran]]:
    """Calcula Moran global para dengue e três indicadores de saneamento."""
    _validate_inference(permutations)
    rows: list[dict[str, float | int | str]] = []
    models: dict[str, Moran] = {}
    for offset, (variable, label) in enumerate(ANALYSIS_VARIABLES.items()):
        np.random.seed(seed + offset)
        values = _aligned_values(analysis_map, weights, variable)
        model = Moran(values, weights, permutations=permutations)
        models[variable] = model
        rows.append(
            {
                "variavel": variable,
                "indicador": label,
                "n": len(values),
                "media": float(np.mean(values)),
                "desvio_padrao": float(np.std(values, ddof=1)),
                "moran_i": float(model.I),
                "moran_esperado": float(model.EI),
                "p_sim": float(model.p_sim),
                "p_sim_bilateral": min(1.0, 2 * float(model.p_sim)),
                "z_sim": float(model.z_sim),
                "permutacoes": permutations,
            }
        )
    return pd.DataFrame(rows), models


def calculate_bivariate_moran(
    analysis_map: gpd.GeoDataFrame,
    weights: W,
    permutations: int = 999,
    seed: int = 142,
) -> tuple[pd.DataFrame, dict[str, Moran_BV]]:
    """Relaciona dengue local ao saneamento dos municípios vizinhos."""
    _validate_inference(permutations)
    dengue = _aligned_values(analysis_map, weights, "taxa_confirmados_100k")
    rows: list[dict[str, float | int | str]] = []
    models: dict[str, Moran_BV] = {}
    for offset, (variable, label) in enumerate(SANITATION_VARIABLES.items()):
        np.random.seed(seed + offset)
        sanitation = _aligned_values(analysis_map, weights, variable)
        model = Moran_BV(dengue, sanitation, weights, permutations=permutations)
        models[variable] = model
        rows.append(
            {
                "variavel_vizinhanca": variable,
                "indicador_vizinhanca": label,
                "n": len(dengue),
                "moran_bivariado_i": float(model.I),
                "p_sim": float(model.p_sim),
                "p_sim_bilateral": min(1.0, 2 * float(model.p_sim)),
                "z_sim": float(model.z_sim),
                "permutacoes": permutations,
            }
        )
    return pd.DataFrame(rows), models


def calculate_local_moran(
    analysis_map: gpd.GeoDataFrame,
    weights: W,
    variable: str = "taxa_confirmados_100k",
    permutations: int = 999,
    seed: int = 242,
    alpha: float = 0.05,
) -> tuple[gpd.GeoDataFrame, Moran_Local]:
    """Calcula LISA e adiciona quadrantes significativos ao GeoDataFrame."""
    _validate_inference(permutations, alpha)
    values = _aligned_values(analysis_map, weights, variable)
    model = Moran_Local(
        values,
        weights,
        permutations=permutations,
        seed=seed,
        n_jobs=1,
        alternative="two-sided",
    )
    ordered = analysis_map.set_index("codigo_municipio").loc[weights.id_order].copy()
    adjusted_p = adjust_spatial_pvalues(model.p_sim)
    significant_quadrant = np.where(adjusted_p < alpha, model.q, 0)
    ordered["lisa_i"] = model.Is
    ordered["lisa_p_sim"] = model.p_sim
    ordered["lisa_p_ajustado_by"] = adjusted_p
    ordered["lisa_quadrante_bruto"] = model.q
    ordered["lisa_quadrante"] = significant_quadrant
    ordered["lisa_cluster"] = pd.Series(
        significant_quadrant, index=ordered.index
    ).map(LISA_LABELS)
    ordered["lisa_significativo"] = adjusted_p < alpha
    return ordered.reset_index(), model


def calculate_rate_sensitivity(analysis_map, weights, permutations=999, seed=442, alpha=0.05):
    """Compara a taxa bruta com Moran de taxas ajustado à população (Assunção–Reis)."""
    _validate_inference(permutations, alpha)
    ordered = analysis_map.set_index("codigo_municipio").loc[weights.id_order]
    events = ordered["casos_confirmados"].to_numpy(dtype=float)
    population = ordered["populacao"].to_numpy(dtype=float)
    _aligned_values(analysis_map, weights, "taxa_confirmados_100k")
    if not np.isfinite(events).all() or not np.isfinite(population).all() or (population <= 0).any():
        raise ValueError("Sensibilidade de taxas exige contagens e populações válidas.")
    np.random.seed(seed)
    global_model = Moran_Rate(events, population, weights, adjusted=True, permutations=permutations)
    local_model = Moran_Local_Rate(events, population, weights, adjusted=True, permutations=permutations, seed=seed, alternative="two-sided")
    if not np.isfinite(global_model.I) or not np.isfinite(local_model.Is).all():
        raise ValueError("Ajuste de taxas produziu estatísticas indefinidas.")
    adjusted = adjust_spatial_pvalues(local_model.p_sim)
    local = pd.DataFrame({
        "codigo_municipio": weights.id_order,
        "lisa_taxa_ajustada_i": local_model.Is,
        "lisa_taxa_ajustada_p_sim": local_model.p_sim,
        "lisa_taxa_ajustada_p_by": adjusted,
        "lisa_taxa_ajustada_quadrante": np.where(adjusted < alpha, local_model.q, 0),
        "alpha": alpha,
    })
    summary = pd.DataFrame([{
        "metodo": "Assuncao-Reis", "moran_i": float(global_model.I),
        "p_sim": float(global_model.p_sim), "permutacoes": permutations,
        "p_sim_bilateral": min(1.0, 2 * float(global_model.p_sim)),
        "alpha": alpha,
    }])
    return summary, local


def calculate_knn_sensitivity(
    analysis_map: gpd.GeoDataFrame,
    neighbors: tuple[int, ...] = (4, 8, 12, 16),
    variable: str = "taxa_confirmados_100k",
    permutations: int = 999,
    seed: int = 342,
) -> pd.DataFrame:
    """Verifica se o Moran global é estável a diferentes números de vizinhos."""
    _validate_inference(permutations)
    rows: list[dict[str, float | int]] = []
    for offset, k in enumerate(neighbors):
        weights = build_knn_weights(analysis_map, k=k)
        values = _aligned_values(analysis_map, weights, variable)
        np.random.seed(seed + offset)
        model = Moran(values, weights, permutations=permutations)
        rows.append(
            {
                "k_vizinhos": k,
                "moran_i": float(model.I),
                "p_sim": float(model.p_sim),
                "p_sim_bilateral": min(1.0, 2 * float(model.p_sim)),
                "z_sim": float(model.z_sim),
                "permutacoes": permutations,
            }
        )
    return pd.DataFrame(rows)


def _map_axes(title: str, figsize: tuple[int, int] = (12, 10)):
    fig, ax = plt.subplots(figsize=figsize)
    fig.patch.set_facecolor(BACKGROUND)
    ax.set_facecolor(BACKGROUND)
    ax.set_title(title + "\nPeríodo SINAN: ano-fonte; não necessariamente ano civil", loc="left", fontsize=15, color=INK, pad=14, weight="bold")
    ax.set_axis_off()
    return fig, ax


def plot_data_coverage(full_map: gpd.GeoDataFrame):
    """Mapeia a flag de notificação fornecida pelo contrato municipal."""
    _require_columns(full_map, {NOTIFICATION_FLAG}, "malha integrada")
    fig, ax = _map_axes("Situação municipal das notificações — 2022")
    full_map.loc[full_map[NOTIFICATION_FLAG].eq(False)].plot(
        ax=ax, color=NEUTRAL, edgecolor="white", linewidth=0.08
    )
    full_map.loc[full_map[NOTIFICATION_FLAG].eq(True)].plot(
        ax=ax, color=BLUE, edgecolor="white", linewidth=0.08
    )
    handles = [
        Line2D([0], [0], marker="s", linestyle="", color=BLUE, markersize=9),
        Line2D([0], [0], marker="s", linestyle="", color=NEUTRAL, markersize=9),
    ]
    ax.legend(
        handles,
        [NOTIFICATION_LABELS[True], NOTIFICATION_LABELS[False]],
        title="Situação",
        loc="lower left",
        frameon=False,
    )
    return fig, ax


def plot_rate_choropleth(full_map: gpd.GeoDataFrame):
    """Cria coroplético quantílico da taxa de casos confirmados."""
    fig, ax = _map_axes("Taxa de casos confirmados de dengue — 2022")
    full_map.plot(
        column="taxa_confirmados_100k",
        scheme="Quantiles",
        k=5,
        cmap="Blues",
        linewidth=0.08,
        edgecolor="white",
        legend=True,
        legend_kwds={"title": "Casos por 100 mil", "loc": "lower left", "frameon": False},
        missing_kwds={
            "color": NEUTRAL,
            "edgecolor": "white",
            "label": "Dados analíticos indisponíveis",
        },
        ax=ax,
    )
    return fig, ax


def plot_global_moran_result(model: Moran, title: str):
    """Usa splot para mostrar distribuição permutada e dispersão de Moran."""
    fig, axes = plot_moran(
        model,
        figsize=(13, 5),
        scatter_kwds={"color": BLUE, "alpha": 0.45, "s": 16, "edgecolor": "none"},
        fitline_kwds={"color": GOLD, "linewidth": 2.2},
    )
    fig.patch.set_facecolor(BACKGROUND)
    fig.suptitle(title + " — ano-fonte SINAN", x=0.04, ha="left", fontsize=15, color=INK, weight="bold")
    for ax in np.ravel(axes):
        ax.set_facecolor(BACKGROUND)
    axes[0].set_title("Distribuição de referência")
    axes[0].set_xlabel(f"Moran I: {model.I:.2f}")
    axes[0].set_ylabel("Densidade")
    axes[1].set_title(f"Diagrama de dispersão de Moran ({model.I:.2f})")
    axes[1].set_xlabel("Taxa de dengue padronizada")
    axes[1].set_ylabel("Defasagem espacial padronizada")
    fig.tight_layout()
    return fig, axes


def plot_bivariate_moran_result(model: Moran_BV, title: str):
    """Usa splot para mostrar Moran bivariado e sua distribuição permutada."""
    fig, axes = plot_moran_bv(
        model,
        figsize=(13, 5),
        scatter_kwds={"color": BLUE_DARK, "alpha": 0.45, "s": 16, "edgecolor": "none"},
        fitline_kwds={"color": GOLD, "linewidth": 2.2},
    )
    fig.patch.set_facecolor(BACKGROUND)
    fig.suptitle(title + " — ano-fonte SINAN", x=0.04, ha="left", fontsize=15, color=INK, weight="bold")
    for ax in np.ravel(axes):
        ax.set_facecolor(BACKGROUND)
    axes[0].set_title("Distribuição de referência")
    axes[0].set_xlabel(f"Moran bivariado I: {model.I:.2f}")
    axes[0].set_ylabel("Densidade")
    axes[1].set_title(f"Diagrama de Moran bivariado ({model.I:.2f})")
    axes[1].set_xlabel("Taxa de dengue padronizada")
    axes[1].set_ylabel("Defasagem espacial do esgotamento")
    fig.tight_layout()
    return fig, axes


def plot_lisa_clusters(
    full_map: gpd.GeoDataFrame,
    lisa_map: gpd.GeoDataFrame,
    model: Moran_Local,
    alpha: float = 0.05,
):
    """Mapeia os agrupamentos LISA após correção FDR-BY."""
    fig, ax = _map_axes("Clusters LISA da taxa de dengue — 2022")
    full_map.plot(ax=ax, color="#eef0f3", edgecolor="white", linewidth=0.08)
    # splot.lisa_cluster usa p bruto: desenhar explicitamente os grupos
    # ajustados evita divergência entre o CSV e a figura.
    _validate_inference(1, alpha)
    _require_columns(lisa_map, {"codigo_municipio", "lisa_p_ajustado_by"}, "mapa LISA")
    if "lisa_quadrante_bruto" in lisa_map:
        quadrants = lisa_map["lisa_quadrante_bruto"].to_numpy()
    else:
        # Compatibilidade com resultados antigos: a ordem pertence aos IDs
        # dos pesos, nunca à posição atual de uma tabela ordenada/filtrada.
        quadrant_by_id = pd.Series(model.q, index=model.w.id_order)
        if not lisa_map["codigo_municipio"].isin(quadrant_by_id.index).all():
            raise ValueError("Município do mapa LISA ausente dos pesos do modelo.")
        quadrants = lisa_map["codigo_municipio"].map(quadrant_by_id).to_numpy()
    labels = pd.Series(np.where(lisa_map["lisa_p_ajustado_by"] < alpha, quadrants, 0), index=lisa_map.index).map(LISA_LABELS)
    colors = {0: NEUTRAL, 1: "#b2182b", 2: "#92c5de", 3: "#2166ac", 4: "#f4a582"}
    for quadrant, label in LISA_LABELS.items():
        subset = lisa_map.loc[labels.eq(label)]
        if len(subset):
            subset.plot(ax=ax, color=colors[quadrant], edgecolor="white", linewidth=0.08)
    ax.legend(handles=[Line2D([0], [0], marker="s", linestyle="", color=colors[q], label=label) for q, label in LISA_LABELS.items()], loc="lower left", frameon=False)
    ax.set_title(
        f"Clusters LISA da taxa de dengue — 2022 (FDR-BY < {alpha:.2f})",
        loc="left",
        fontsize=15,
        color=INK,
        pad=14,
        weight="bold",
    )
    legend = ax.get_legend()
    if legend is not None:
        translated_labels = {
            "HH": "Alto–Alto",
            "HL": "Alto–Baixo",
            "LH": "Baixo–Alto",
            "LL": "Baixo–Baixo",
            "ns": "Não significativo",
        }
        for text in legend.get_texts():
            text.set_text(translated_labels.get(text.get_text(), text.get_text()))
    return fig, ax


def save_figure(fig, path: Path, dpi: int = 180) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=dpi, bbox_inches="tight", facecolor=fig.get_facecolor())


def run_analysis(
    data_path: Path = DEFAULT_DATA_PATH,
    boundary_path: Path = DEFAULT_BOUNDARY_PATH,
    figure_dir: Path = DEFAULT_FIGURE_DIR,
    result_dir: Path = DEFAULT_RESULT_DIR,
    k: int = 8,
    permutations: int = 999,
    seed: int = 42,
) -> dict[str, object]:
    """Executa a EDA espacial, salva resultados tabulares e exporta figuras."""
    full_map, analysis_map, audit = load_spatial_data(data_path, boundary_path)
    weights = build_knn_weights(analysis_map, k=k)
    global_table, global_models = calculate_global_moran(
        analysis_map, weights, permutations=permutations, seed=seed
    )
    bivariate_table, bivariate_models = calculate_bivariate_moran(
        analysis_map, weights, permutations=permutations, seed=seed + 100
    )
    lisa_map, lisa_model = calculate_local_moran(
        analysis_map,
        weights,
        permutations=permutations,
        seed=seed + 200,
    )
    sensitivity = calculate_knn_sensitivity(
        analysis_map,
        permutations=permutations,
        seed=seed + 300,
    )
    rate_sensitivity, rate_local = calculate_rate_sensitivity(
        analysis_map, weights, permutations=permutations, seed=seed + 400
    )

    result_dir.mkdir(parents=True, exist_ok=True)
    audit.to_csv(result_dir / "auditoria_geografica_2022.csv", index=False)
    global_table.to_csv(result_dir / "moran_global_2022.csv", index=False)
    bivariate_table.to_csv(result_dir / "moran_bivariado_2022.csv", index=False)
    sensitivity.to_csv(result_dir / "sensibilidade_knn_2022.csv", index=False)
    rate_sensitivity.to_csv(result_dir / "sensibilidade_taxa_ajustada_2022.csv", index=False)
    rate_local.to_csv(result_dir / "lisa_taxa_ajustada_2022.csv", index=False)
    lisa_map.drop(columns="geometry").to_csv(
        result_dir / "lisa_taxa_confirmados_2022.csv", index=False
    )

    figures = []
    fig, _ = plot_data_coverage(full_map)
    figures.append(fig)
    save_figure(fig, figure_dir / "01_cobertura_sinan_2022.png")

    fig, _ = plot_rate_choropleth(full_map)
    figures.append(fig)
    save_figure(fig, figure_dir / "02_taxa_confirmados_2022.png")

    fig, _ = plot_global_moran_result(
        global_models["taxa_confirmados_100k"],
        "Autocorrelação espacial global da taxa de dengue — 2022",
    )
    figures.append(fig)
    save_figure(fig, figure_dir / "03_moran_global_taxa_2022.png")

    fig, _ = plot_lisa_clusters(full_map, lisa_map, lisa_model)
    figures.append(fig)
    save_figure(fig, figure_dir / "04_lisa_taxa_2022.png")

    fig, _ = plot_bivariate_moran_result(
        bivariate_models["pct_esgoto_rede_geral_ou_pluvial"],
        "Moran bivariado: dengue e esgotamento da vizinhança — 2022",
    )
    figures.append(fig)
    save_figure(fig, figure_dir / "05_moran_bivariado_esgoto_2022.png")

    for figure in figures:
        plt.close(figure)

    return {
        "malha_completa": full_map,
        "base_analise": analysis_map,
        "auditoria": audit,
        "pesos": weights,
        "moran_global": global_table,
        "modelos_moran_global": global_models,
        "moran_bivariado": bivariate_table,
        "modelos_moran_bivariado": bivariate_models,
        "lisa": lisa_map,
        "modelo_lisa": lisa_model,
        "sensibilidade_knn": sensitivity,
        "sensibilidade_taxa": rate_sensitivity,
        "lisa_taxa_ajustada": rate_local,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=DEFAULT_DATA_PATH)
    parser.add_argument("--boundaries", type=Path, default=DEFAULT_BOUNDARY_PATH)
    parser.add_argument("--figures", type=Path, default=DEFAULT_FIGURE_DIR)
    parser.add_argument("--results", type=Path, default=DEFAULT_RESULT_DIR)
    parser.add_argument("--neighbors", type=int, default=8)
    parser.add_argument("--permutations", type=int, default=999)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    outputs = run_analysis(
        data_path=args.data,
        boundary_path=args.boundaries,
        figure_dir=args.figures,
        result_dir=args.results,
        k=args.neighbors,
        permutations=args.permutations,
        seed=args.seed,
    )
    print(outputs["auditoria"].to_string(index=False))
    print(outputs["moran_global"].to_string(index=False))
    print(outputs["moran_bivariado"].to_string(index=False))
    print(outputs["sensibilidade_knn"].to_string(index=False))


if __name__ == "__main__":
    main()
