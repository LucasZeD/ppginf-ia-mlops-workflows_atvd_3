"""Leitura da carteira de apólices e agrupamento por município."""

import csv
from pathlib import Path


def ler_carteira(caminho: Path) -> list[dict]:
    """Ler o CSV de apólices e converter os campos numéricos.

    A conversão ocorre na leitura para que um valor malformado interrompa o
    processo antes de qualquer chamada externa, e não no meio do cálculo.
    """
    with open(caminho, encoding="utf-8", newline="") as arquivo:
        linhas = list(csv.DictReader(arquivo))
    apolices = []
    for linha in linhas:
        apolices.append(
            {
                "apolice": linha["apolice"],
                "municipio": linha["municipio"],
                "uf": linha["uf"],
                "latitude": float(linha["latitude"]),
                "longitude": float(linha["longitude"]),
                "cultura": linha["cultura"],
                "limite_chuva_mm": float(linha["limite_chuva_mm"]),
                "valor_segurado": float(linha["valor_segurado"]),
                "fator": float(linha["fator"]),
            }
        )
    return apolices


def municipios_unicos(apolices: list[dict]) -> list[dict]:
    """Reduzir a carteira a um registro por município.

    Várias apólices compartilham o mesmo município. Consultar cada município
    uma única vez reduz o volume de chamadas às APIs, mantém o consumo da cota
    gratuita do OpenWeatherMap proporcional ao número de municípios e garante
    que todas as apólices do mesmo local sejam avaliadas com o mesmo dado.
    """
    vistos: dict[tuple[str, str], dict] = {}
    for apolice in apolices:
        chave = (apolice["municipio"], apolice["uf"])
        if chave not in vistos:
            vistos[chave] = {
                "nome": apolice["municipio"],
                "uf": apolice["uf"],
                "latitude": apolice["latitude"],
                "longitude": apolice["longitude"],
            }
    return list(vistos.values())
