"""Base UF × dia de calendário para exploração de clima e dengue.

Dia de notificação é uma data administrativa local; o dia meteorológico é UTC.
As correlações descritivas são calculadas dentro de UF, com desfecho e amostra
comuns. Não são estimativas de efeito climático ou de saneamento.
"""

from __future__ import annotations

import argparse
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from utils.analysis_pipeline import SINAN_DIR, PROCESSED_DIR, scan_sinan
from utils.aggregate_sources import UF_CODES, classificar_residencia_calendario
from utils.inmet_pipeline import clean_inmet, daily_weather, verify_publication


def build_daily_uf(weather_path: Path, year: int = 2010, source_dir: Path = SINAN_DIR,
                   output_dir: Path = PROCESSED_DIR, fixed_stations: int = 3,
                   minimum_station_coverage: float = 0.8) -> pl.DataFrame:
    if year >= date.today().year:
        raise ValueError("Comparações anuais exigem ano encerrado.")
    expected = source_dir / f"DENGBR{year % 100:02d}.parquet"
    if not expected.exists():
        raise FileNotFoundError(f"Fonte anual SINAN ausente: {expected}")
    sinan = scan_sinan(source_dir, years=[year - 1, year, year + 1])
    population = pl.read_parquet(output_dir / "ibge_populacao_municipio_ano.parquet").filter(pl.col("ano") == year)
    if not population.height or population["codigo_municipio"].n_unique() != population.height:
        raise ValueError(f"Catálogo municipal ausente ou duplicado em {year}")
    classified = classificar_residencia_calendario(sinan, population, year)
    audit = classified.group_by("ano_arquivo", "situacao").len(name="registros").sort("ano_arquivo", "situacao").collect()
    counts = (classified.filter(pl.col("situacao") == "incluido")
              .with_columns(pl.col("codigo_municipio").str.slice(0, 2).replace_strict(UF_CODES).alias("UF"))
              .group_by("UF", "data_notificacao")
              .agg(pl.len().alias("notificacoes_dengue"), pl.col("caso_confirmado").sum().alias("casos_confirmados"))
              .rename({"data_notificacao": "DATA"}).collect())
    total = audit.filter(pl.col("situacao") == "incluido")["registros"].sum()
    if not total or counts["notificacoes_dengue"].sum() != total:
        raise ValueError(f"SINAN {year}: contagem diária vazia ou divergente da auditoria")
    verify_publication(weather_path)
    raw_weather = pl.scan_parquet(weather_path)
    # Aceita a saída canônica do ingestor e os headers dos parquets legados.
    cleaned, _ = clean_inmet(raw_weather)
    # Viradas de ano podem estar no arquivo de um ano adjacente. Agregar pela
    # data observada, mas não ocultar datas inválidas do arquivo do ano-alvo.
    first_day, last_day = date(year, 1, 1), date(year, 12, 31)
    target_weather = cleaned.filter(
        pl.col("DATA").is_between(first_day, last_day)
        | ((pl.col("DATA") == last_day + timedelta(days=1)) & (pl.col("HORA_UTC_NUM") == 0))
        | (pl.col("DATA").is_null() & (pl.col("ANO_REFERENCIA").cast(pl.Int32, strict=False) == year))
    )
    weather = daily_weather(
        target_weather, start_date=first_day, end_date=last_day,
        fixed_stations=fixed_stations, minimum_station_coverage=minimum_station_coverage,
    ).collect(engine="streaming")
    dates = pl.DataFrame({"DATA": pl.date_range(date(year, 1, 1), date(year, 12, 31), eager=True)})
    grid = pl.DataFrame({"UF": list(UF_CODES.values())}).join(dates, how="cross")
    result = grid.join(counts, on=["UF", "DATA"], how="left", validate="1:1").with_columns(
        pl.col("notificacoes_dengue", "casos_confirmados").fill_null(0)
    ).join(weather, on=["UF", "DATA"], how="left", validate="1:1").sort("UF", "DATA").with_columns(
        # Metadados da coorte são constantes no ano, mesmo em dias sem medição.
        pl.col("n_estacoes_painel_fixo").forward_fill().backward_fill().over("UF").fill_null(0),
        pl.col("estacoes_painel_fixo").forward_fill().backward_fill().over("UF"),
    )
    # Ausência de meteorologia permanece nula; nunca vira dia seco.
    output_dir.mkdir(parents=True, exist_ok=True)
    audit.write_csv(output_dir / f"auditoria_clima_sinan_{year}.csv")
    result.write_parquet(output_dir / f"INMET_x_PYSUS_{year}_diario_uf.parquet")
    return result


CLIMA = ["temp_media_c", "precip_media_mm", "umidade_media_pct"]
CLIMA_FIXO = [f"fixo_{column}" for column in CLIMA]


def dias_comuns(frame: pl.DataFrame, lag_days: int = 0) -> pl.DataFrame:
    """Seleciona exatamente os pares usados pelos gráficos e pelas correlações."""
    if lag_days < 0:
        raise ValueError("Defasagem deve ser não negativa.")
    if frame.select(pl.struct("UF", "DATA").n_unique()).item() != frame.height:
        raise ValueError("UF/data duplicados; a correlação exige observações únicas")
    if frame["DATA"].null_count() or frame["UF"].null_count():
        raise ValueError("UF/data não podem ser nulos.")
    if frame.select(pl.col("DATA").dt.year().n_unique()).item() != 1:
        raise ValueError("Compare um ano por vez: a composição fixa é definida por UF/ano.")
    if not set(CLIMA_FIXO).issubset(frame.columns):
        raise ValueError("Regenere a integração climática com o painel fixo de estações.")
    shifted = frame.sort("UF", "DATA").with_columns([
        pl.col(column).shift(lag_days).over("UF").alias(column) for column in [*CLIMA, *CLIMA_FIXO]
    ])
    # Exigir dias adjacentes impede interpretar um deslocamento de linhas
    # como dias quando o chamador fornece uma série com lacunas.
    gaps = frame.sort("UF", "DATA").with_columns(pl.col("DATA").diff().over("UF").dt.total_days().alias("gap")).filter(pl.col("gap") > 1)
    if gaps.height:
        raise ValueError("Complete a grade de calendário antes de calcular defasagens.")
    return shifted.drop_nulls([*CLIMA, *CLIMA_FIXO, "notificacoes_dengue"])


def within_uf_correlations(frame: pl.DataFrame, lag_days: int = 28) -> pl.DataFrame:
    complete = dias_comuns(frame, lag_days)
    results = []
    for method, prefix in [("estacoes_disponiveis", ""), ("painel_fixo", "fixo_")]:
        summary = complete.group_by("UF").agg(
            pl.len().alias("dias_completos_comuns"),
            *[pl.when((pl.len() >= 30) & (pl.col(prefix + column).std() > 0) & (pl.col("notificacoes_dengue").std() > 0))
              .then(pl.corr(prefix + column, "notificacoes_dengue")).otherwise(None).alias(f"r_{column}") for column in CLIMA],
        )
        results.append(frame.select("UF").unique().join(summary, on="UF", how="left").with_columns(
            pl.col("dias_completos_comuns").fill_null(0),
            pl.lit(method).alias("metodo"), pl.lit(lag_days).alias("defasagem_dias"),
        ))
    return pl.concat(results).sort("UF", "metodo")


def chuva_antecedente_por_uf(frame: pl.DataFrame) -> pl.DataFrame:
    """Correlaciona chuva acumulada antes da notificação em uma amostra comum por UF."""
    # Valida o calendário integralmente, antes de criar janelas e defasagens.
    dias_comuns(frame)
    colunas = {(janela, atraso): f"chuva_{janela}d_lag{atraso}"
               for janela in (7, 28) for atraso in (1, 28)}
    medidas = frame.sort("UF", "DATA").with_columns(
        pl.col("fixo_precip_media_mm").rolling_sum(janela, min_samples=janela)
        .shift(atraso).over("UF").alias(nome) for (janela, atraso), nome in colunas.items()
    )
    comuns = medidas.drop_nulls([*colunas.values(), "notificacoes_dengue"])
    cobertura = frame.group_by("UF").len(name="dias_calendario")
    resultados = []
    for (janela, atraso), nome in colunas.items():
        estimativas = comuns.group_by("UF").agg(
            pl.len().alias("dias_comuns"),
            pl.when((pl.len() >= 30) & (pl.col(nome).std() > 0) & (pl.col("notificacoes_dengue").std() > 0))
            .then(pl.corr(nome, "notificacoes_dengue", method="spearman")).alias("rho_spearman"),
        )
        resultados.append(cobertura.join(estimativas, on="UF", how="left").with_columns(
            pl.col("dias_comuns").fill_null(0), pl.lit(janela).alias("janela_dias"),
            pl.lit(atraso).alias("antecedencia_dias")))
    return pl.concat(resultados).sort("UF", "janela_dias", "antecedencia_dias").with_columns(
        (100 * pl.col("dias_comuns") / pl.col("dias_calendario")).alias("cobertura_pct"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("weather", type=Path)
    parser.add_argument("--year", type=int, default=2010)
    parser.add_argument("--fixed-stations", type=int, default=3)
    parser.add_argument("--minimum-station-coverage", type=float, default=0.8)
    args = parser.parse_args()
    print(build_daily_uf(args.weather, args.year, fixed_stations=args.fixed_stations,
                         minimum_station_coverage=args.minimum_station_coverage))


if __name__ == "__main__":
    main()
