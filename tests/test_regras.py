import traceback
from datetime import date, timedelta
from decimal import Decimal as D

import pytest
import requests

from flows import fontes
from flows.carteira import ler_apolices, municipios_unicos
from flows.regras import decidir, eh_suspeito, falhas_demais, resumir_chuva

APOLICE = {"limite_chuva_mm": D(150), "valor_segurado": D(95000), "fator": D("0.35")}
HOJE = date(2026, 12, 10)


def clima(chuva, previsao="0", situacao="ok"):
    return {"situacao": situacao, "chuva_30d_mm": D(chuva), "previsao_7d_mm": D(previsao),
            "diferenca_temp": D("3.5"), "erro": "x"}


@pytest.mark.parametrize("chuva,previsao,esperado", [
    ("149.99", "0", "indenizacao"),
    ("150", "4.99", "alerta"),     # no limite não indeniza
    ("180", "0", "alerta"),        # 1,2 x limite ainda alerta
    ("180.01", "0", "sem_acao"),
    ("160", "5", "sem_acao"),      # previsão de 5 mm já não alerta
])
def test_decisao(chuva, previsao, esperado):
    assert decidir(APOLICE, clima(chuva, previsao))["decisao"] == esperado


def test_valor_da_indenizacao():
    assert decidir(APOLICE, clima("0"))["valor_indenizacao"] == D("33250.00")


@pytest.mark.parametrize("c", [clima("0", situacao="suspeito"), clima("0", situacao="falha"), None])
def test_conferencia_manual_nao_paga(c):
    d = decidir(APOLICE, c)
    assert (d["decisao"], d["valor_indenizacao"]) == ("conferencia_manual", 0)


def test_limites_da_coleta():
    assert not eh_suspeito(3.0) and eh_suspeito(3.01)
    assert not falhas_demais(4, 20) and falhas_demais(5, 20)


def test_janelas_de_chuva_e_dia_sem_valor():
    dias = [(HOJE + timedelta(days=d)).isoformat() for d in range(-30, 7)]
    assert resumir_chuva(dias, [1] * 30 + [2] * 7, HOJE) == (30, 14)
    with pytest.raises(ValueError):
        resumir_chuva(dias, [None] + [1] * 36, HOJE)


def test_carteira():
    apolices = ler_apolices()
    assert (len(apolices), len(municipios_unicos(apolices))) == (40, 20)


def test_erro_nao_expoe_a_chave(monkeypatch):
    def falha(url, params, timeout):
        raise requests.ConnectionError(f"{url}?appid={params['appid']}")
    monkeypatch.setattr(requests, "get", falha)
    chave = "-".join(["CHAVE", "SECRETA"])   # montada: o traceback mostra esta linha do código
    with pytest.raises(fontes.ErroFonte) as e:
        fontes.openweathermap({"latitude": "0", "longitude": "0"}, chave)
    assert chave not in "".join(traceback.format_exception(e.value))
