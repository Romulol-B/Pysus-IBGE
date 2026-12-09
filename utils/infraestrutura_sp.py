"""Prepara a referência municipal de SP a partir dos arquivos públicos CNES e REGIC."""
import argparse
import ftplib
import hashlib
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen
from xml.etree import ElementTree
from zipfile import ZipFile

import pandas as pd
from dbfread import DBF
from pyreaddbc import dbc2dbf

from utils.analysis_pipeline import PROJECT_ROOT, PROCESSED_DIR

FTP = "/dissemin/publicos/CNES/200508_/Dados"
REGIC = ("https://geoftp.ibge.gov.br/organizacao_do_territorio/divisao_regional/"
         "regioes_de_influencia_das_cidades/Regioes_de_influencia_das_cidades_2018_Resultados_definitivos/"
         "base_tabular/REGIC2018_Arranjos_Populacionais_v2.ods")
CAMPOS = {"ST": ["CNES"], "LT": ["CNES", "QT_EXIST", "QT_SUS"],
          "EQ": ["CNES", "QT_USO"], "SR": ["CNES", "SERV_ESP", "CLASS_SR"]}


def baixar(url, destino):
    if destino.is_file():
        return
    with TemporaryDirectory(dir=destino.parent) as temporario:
        parcial = Path(temporario) / destino.name
        with parcial.open("wb") as out:
            if url.startswith("ftp:"):
                with ftplib.FTP("ftp.datasus.gov.br", timeout=90) as ftp:
                    ftp.login()
                    ftp.retrbinary("RETR " + url.split(".gov.br", 1)[1], out.write)
            else:
                with urlopen(url, timeout=90) as response:
                    out.write(response.read())
        os.replace(parcial, destino)


def ler_arranjos(path):
    with ZipFile(path) as archive:
        xml = ElementTree.fromstring(archive.read("content.xml"))
    folha = next(t for t in xml.findall(".//{*}table")
                 if "Arranjos_Populacionais" in t.attrib.values())
    linhas = [["".join(c.itertext()) for c in row.findall("{*}table-cell")[:4]]
              for row in folha.findall("{*}table-row")]
    if linhas[0][:4] != ["Codmun", "Nome do Município", "Código do AP", "Nome do Arranjo Populacional"]:
        raise ValueError("Cabeçalho inesperado na REGIC")
    registros = []
    for row in linhas[1:]:
        if not row or not row[0].startswith("35"):
            continue
        codigo, _, nucleo, nome = row
        if not (len(codigo) == len(nucleo) == 7 and codigo.isdigit() and nucleo.isdigit() and nome):
            raise ValueError(f"Vínculo REGIC inválido para {codigo}")
        registros.append((codigo[:6], nucleo[:6], nome))
    if not registros:
        raise ValueError("REGIC sem integrantes de arranjo em SP")
    return pd.DataFrame(registros, columns=["codigo_municipio", "nucleo_regic", "arranjo_regic"])


def grupo_cnes(path, grupo, ano):
    with TemporaryDirectory() as tmp:
        dbf = Path(tmp) / "dados.dbf"
        dbc2dbf(str(path), str(dbf))
        tabela = DBF(dbf, raw=True)
        campos = ["CODUFMUN", "COMPETEN", *CAMPOS[grupo]]
        if not set(campos).issubset(tabela.field_names):
            raise ValueError(f"Colunas CNES ausentes em {path.name}")
        quadro = pd.DataFrame.from_records(
            (tuple(row[c].decode("ascii").strip() for c in campos) for row in tabela),
            columns=campos)
        if len(quadro) != len(tabela) or quadro.empty:
            raise ValueError(f"DBF vazio ou incompleto: {path}")
    if (set(quadro.COMPETEN) != {f"{ano}01"} or not quadro.CODUFMUN.str.fullmatch(r"35\d{4}").all()
            or not quadro.CNES.str.fullmatch(r"\d{7}").all()):
        raise ValueError(f"Competência, estabelecimento ou município incompatível em {path}")
    for c in quadro.filter(regex="^QT_"):
        quadro[c] = pd.to_numeric(quadro[c], errors="raise")
        if quadro[c].isna().any() or (quadro[c] < 0).any():
            raise ValueError(f"Quantidade inválida em {c}, {path.name}")
    por_cidade = quadro.groupby("CODUFMUN")
    if grupo == "ST":
        return por_cidade.CNES.nunique().to_frame("estabelecimentos")
    if grupo == "LT":
        leitos = por_cidade.agg(leitos_existentes=("QT_EXIST", "sum"), leitos_sus=("QT_SUS", "sum"))
        unidades = quadro.loc[quadro.QT_EXIST.gt(0)].groupby("CODUFMUN").CNES.nunique()
        return leitos.assign(unidades_com_leito=unidades.reindex(leitos.index, fill_value=0))
    if grupo == "EQ":
        return por_cidade.QT_USO.sum().to_frame("equipamentos_em_uso")
    return (quadro.drop_duplicates(["CODUFMUN", "CNES", "SERV_ESP", "CLASS_SR"])
            .groupby("CODUFMUN").size().to_frame("servicos_classes_por_unidade"))


def preparar(cache, destino, populacao):
    cache.mkdir(parents=True, exist_ok=True)
    fontes = {}
    def fonte(url):
        path = cache / url.rsplit("/", 1)[1]
        baixar(url, path)
        fontes[path.name] = {"url": url, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
        return path

    arranjos = ler_arranjos(fonte(REGIC))
    partes = []
    for ano in (2010, 2022):
        grade = populacao.loc[(populacao.ano == ano) & populacao.codigo_municipio.str.startswith("35"),
                              ["codigo_municipio", "ano"]].set_index("codigo_municipio", verify_integrity=True)
        if len(grade) != 645:
            raise ValueError(f"Grade IBGE incompleta em {ano}")
        for grupo in CAMPOS:
            nome = f"{grupo}SP{ano % 100:02}01.dbc"
            agregado = grupo_cnes(fonte(f"ftp://ftp.datasus.gov.br{FTP}/{grupo}/{nome}"), grupo, ano)
            if not agregado.index.isin(grade.index).all():
                raise ValueError(f"Município CNES fora da grade em {nome}")
            grade = grade.join(agregado, validate="1:1")
        # Ausência em LT/EQ/SR representa zero cadastrado somente se há cadastro ST.
        recursos = grade.columns.difference(["ano", "estabelecimentos"])
        cadastrado = grade.estabelecimentos.notna()
        if grade.loc[~cadastrado, recursos].notna().any().any():
            raise ValueError("Recursos sem município no cadastro ST")
        grade.loc[cadastrado, recursos] = grade.loc[cadastrado, recursos].fillna(0)
        partes.append(grade.reset_index().merge(arranjos, on="codigo_municipio", how="left", validate="1:1"))
    painel = pd.concat(partes).sort_values(["ano", "codigo_municipio"])
    destino.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destino) as staging:
        p = Path(staging) / "infraestrutura_sp.csv"
        painel.to_csv(p, index=False, float_format="%.0f", lineterminator="\n")
        meta = {"fontes": fontes, "sha256": hashlib.sha256(p.read_bytes()).hexdigest(),
                "linhas": len(painel), "competencias": [201001, 202201], "referencia_territorial": "REGIC 2018"}
        m = p.with_suffix(".json")
        m.write_text(json.dumps(meta, ensure_ascii=False, indent=2) + "\n")
        os.replace(p, destino / p.name)
        os.replace(m, destino / m.name)
    return painel


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=PROJECT_ROOT / "data/raw/cnes")
    parser.add_argument("--destino", type=Path, default=PROJECT_ROOT / "referencias/cnes")
    args = parser.parse_args()
    pop = pd.read_parquet(PROCESSED_DIR / "ibge_populacao_municipio_ano.parquet", columns=["ano", "codigo_municipio"])
    print(preparar(args.cache, args.destino, pop).groupby("ano").estabelecimentos.agg(["count", "sum"]))
