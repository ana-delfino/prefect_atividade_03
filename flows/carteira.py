"""Leitura da carteira de apólices (carteira.csv, dentro da imagem)."""

import csv
from decimal import Decimal
from pathlib import Path

ARQUIVO = Path(__file__).parent.parent / "carteira.csv"


def ler_apolices() -> list[dict]:
    with ARQUIVO.open(encoding="utf-8-sig", newline="") as f:
        linhas = list(csv.DictReader(f))
    for linha in linhas:
        for campo in ("limite_chuva_mm", "valor_segurado", "fator"):
            linha[campo] = Decimal(linha[campo])
    return linhas


def municipios_unicos(apolices: list[dict]) -> list[dict]:
    """Um item por município, mesmo que ele tenha várias apólices."""
    unicos = {}
    for a in apolices:
        unicos.setdefault(
            (a["municipio"], a["uf"]),
            {
                "municipio": a["municipio"],
                "uf": a["uf"],
                "latitude": a["latitude"],
                "longitude": a["longitude"],
            },
        )
    return list(unicos.values())
