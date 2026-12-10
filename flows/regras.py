"""Regras de negócio puras: sem Prefect, sem rede e sem banco."""

from datetime import date, timedelta
from decimal import Decimal

DIFERENCA_MAXIMA_TEMP = 3.0          # °C
PERCENTUAL_MAXIMO_FALHAS = 20        # %
MARGEM_ALERTA = Decimal("1.2")       # 20% acima do limite
PREVISAO_MAXIMA_ALERTA = Decimal("5")  # mm em 7 dias


def resumir_chuva(dias: list[str], chuvas: list, hoje: date) -> tuple[float, float]:
    """Separa a série em 30 dias antes de hoje e 7 dias a partir de hoje.

    Dia ausente ou sem valor é erro: tratá-lo como 0 mm poderia pagar uma
    indenização indevida.
    """
    serie = dict(zip(dias, chuvas))

    def somar(inicio: int, fim: int) -> float:
        valores = [serie.get((hoje + timedelta(days=d)).isoformat()) for d in range(inicio, fim)]
        if any(v is None for v in valores):
            raise ValueError("série de chuva incompleta")
        return round(sum(valores), 2)

    return somar(-30, 0), somar(0, 7)


def diferenca_temperatura(a: float, b: float) -> float:
    return round(abs(a - b), 2)


def eh_suspeito(diferenca: float) -> bool:
    return diferenca > DIFERENCA_MAXIMA_TEMP


def falhas_demais(falhas: int, total: int) -> bool:
    return falhas * 100 > total * PERCENTUAL_MAXIMO_FALHAS


def decidir(apolice: dict, clima: dict | None) -> dict:
    """Decide o que fazer com uma apólice a partir do clima do município."""
    resultado = {"valor_indenizacao": Decimal("0"), "chuva_30d_mm": None, "previsao_7d_mm": None}

    if clima is None:
        return resultado | {"decisao": "conferencia_manual", "motivo": "município sem coleta"}

    resultado["chuva_30d_mm"] = clima["chuva_30d_mm"]
    resultado["previsao_7d_mm"] = clima["previsao_7d_mm"]

    if clima["situacao"] == "falha":
        return resultado | {
            "decisao": "conferencia_manual",
            "motivo": f"falha na coleta: {clima['erro']}",
        }
    if clima["situacao"] == "suspeito":
        return resultado | {
            "decisao": "conferencia_manual",
            "motivo": f"município suspeito: fontes diferem {clima['diferenca_temp']} °C",
        }

    chuva, previsao = clima["chuva_30d_mm"], clima["previsao_7d_mm"]
    limite = apolice["limite_chuva_mm"]

    if chuva < limite:
        return resultado | {
            "decisao": "indenizacao",
            "motivo": f"chuva {chuva} mm < limite {limite} mm",
            "valor_indenizacao": (apolice["valor_segurado"] * apolice["fator"]).quantize(Decimal("0.01")),
        }
    if chuva <= limite * MARGEM_ALERTA and previsao < PREVISAO_MAXIMA_ALERTA:
        return resultado | {
            "decisao": "alerta",
            "motivo": f"chuva {chuva} mm perto do limite {limite} mm e previsão de só {previsao} mm",
        }
    return resultado | {"decisao": "sem_acao", "motivo": f"chuva {chuva} mm, limite {limite} mm"}
