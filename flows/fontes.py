"""Acesso às APIs de clima. Nenhuma mensagem de erro daqui contém URL ou chave."""

from datetime import date

import requests

from flows.regras import resumir_chuva

TIMEOUT = 15


class ErroFonte(Exception):
    """Falha de uma fonte de dados. Vale a pena tentar de novo."""


class ErroDefinitivo(ErroFonte):
    """Falha que não se resolve tentando de novo (ex.: chave inválida)."""


def _get_json(fonte: str, url: str, params: dict) -> dict:
    # A mensagem das exceções do requests traz a URL completa, com a chave.
    # Por isso o erro é levantado FORA do except: assim a exceção original não
    # fica anexada (__context__) e não aparece no traceback do log.
    erro = None
    try:
        resp = requests.get(url, params=params, timeout=TIMEOUT)
        if resp.ok:
            return resp.json()
    except requests.RequestException as e:
        erro = type(e).__name__
    if erro:
        raise ErroFonte(f"{fonte}: {erro}")
    if 400 <= resp.status_code < 500 and resp.status_code not in (408, 429):
        dica = " (chave inválida ou não ativada)" if resp.status_code == 401 else ""
        raise ErroDefinitivo(f"{fonte} respondeu HTTP {resp.status_code}{dica}")
    raise ErroFonte(f"{fonte} respondeu HTTP {resp.status_code}")


def open_meteo(municipio: dict, hoje: date) -> dict:
    dados = _get_json(
        "Open-Meteo",
        "https://api.open-meteo.com/v1/forecast",
        {
            "latitude": municipio["latitude"],
            "longitude": municipio["longitude"],
            "past_days": 30,
            "forecast_days": 7,
            "daily": "precipitation_sum",
            "current": "temperature_2m",
            "timezone": "America/Sao_Paulo",
        },
    )
    try:
        chuva, previsao = resumir_chuva(
            dados["daily"]["time"], dados["daily"]["precipitation_sum"], hoje
        )
        temperatura = float(dados["current"]["temperature_2m"])
    except (KeyError, TypeError, ValueError) as e:
        raise ErroFonte(f"Open-Meteo: resposta inválida ({e})")
    return {
        "chuva_30d_mm": chuva,
        "previsao_7d_mm": previsao,
        "temperatura": temperatura,
        "bruto": dados,
    }


def openweathermap(municipio: dict, api_key: str) -> dict:
    dados = _get_json(
        "OpenWeatherMap",
        "https://api.openweathermap.org/data/2.5/weather",
        {
            "lat": municipio["latitude"],
            "lon": municipio["longitude"],
            "units": "metric",
            "appid": api_key,
        },
    )
    try:
        return {"temperatura": float(dados["main"]["temp"]), "bruto": dados}
    except (KeyError, TypeError, ValueError):
        raise ErroFonte("OpenWeatherMap: resposta sem temperatura")
