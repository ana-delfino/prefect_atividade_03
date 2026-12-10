"""Pipeline 1: coleta o clima de cada município nas duas fontes."""

from datetime import date, datetime
from zoneinfo import ZoneInfo

from prefect import flow, get_run_logger, runtime, task
from prefect.blocks.system import Secret
from prefect.concurrency.sync import rate_limit
from prefect.task_runners import ThreadPoolTaskRunner

from flows import auditoria, fontes
from flows.carteira import ler_apolices, municipios_unicos
from flows.regras import diferenca_temperatura, eh_suspeito, falhas_demais

SECRET_OPENWEATHER = "openweathermap-api-key"
LIMITE_OPENWEATHER = "openweathermap"   # limite global criado no deploy.py


def vale_tentar_de_novo(task, task_run, state) -> bool:
    try:
        state.result()
    except fontes.ErroDefinitivo:
        return False   # ex.: 401. Tentar de novo não muda a resposta.
    except Exception:
        return True
    return False


RETENTATIVAS = dict(
    retries=3,
    retry_delay_seconds=[5, 15, 30],
    retry_jitter_factor=0.5,   # evita que todos os municípios voltem juntos
    retry_condition_fn=vale_tentar_de_novo,
)


@task(task_run_name="open-meteo {municipio[municipio]}", **RETENTATIVAS)
def capturar_open_meteo(municipio: dict, hoje: date) -> dict:
    return fontes.open_meteo(municipio, hoje)


@task(task_run_name="openweather {municipio[municipio]}", **RETENTATIVAS)
def capturar_openweather(municipio: dict) -> dict:
    # Plano gratuito: 60 chamadas por minuto, somando todos os workers.
    rate_limit(LIMITE_OPENWEATHER)
    return fontes.openweathermap(municipio, Secret.load(SECRET_OPENWEATHER).get())


@task(retries=3, retry_delay_seconds=10)
def gravar_coleta(coleta: dict, municipios: list[dict]) -> None:
    auditoria.gravar_coleta(coleta, municipios)


def consolidar(municipio: dict, futuro_om, futuro_ow) -> dict:
    """Junta as duas fontes. Um município que falhou vira dado, não exceção."""
    om = futuro_om.result(raise_on_failure=False)
    ow = futuro_ow.result(raise_on_failure=False)
    erros = [str(r) or type(r).__name__ for r in (om, ow) if isinstance(r, Exception)]
    om = {} if isinstance(om, Exception) else om
    ow = {} if isinstance(ow, Exception) else ow

    diferenca = None
    if erros:
        situacao = "falha"
    else:
        diferenca = diferenca_temperatura(om["temperatura"], ow["temperatura"])
        situacao = "suspeito" if eh_suspeito(diferenca) else "ok"

    return {
        "municipio": municipio["municipio"],
        "uf": municipio["uf"],
        "situacao": situacao,
        "chuva_30d_mm": om.get("chuva_30d_mm"),
        "previsao_7d_mm": om.get("previsao_7d_mm"),
        "temp_open_meteo": om.get("temperatura"),
        "temp_openweather": ow.get("temperatura"),
        "diferenca_temp": diferenca,
        "erro": "; ".join(erros) or None,
        "resposta_bruta": {"open_meteo": om.get("bruto"), "openweathermap": ow.get("bruto")},
    }


@flow(name="coleta-climatica", task_runner=ThreadPoolTaskRunner(max_workers=20))
def coleta_climatica() -> dict:
    log = get_run_logger()
    hoje = datetime.now(ZoneInfo("America/Sao_Paulo")).date()
    municipios = municipios_unicos(ler_apolices())
    log.info("Coleta de %s: %d municípios", hoje.isoformat(), len(municipios))

    # Fan-out: uma task run por município em cada fonte.
    futuros_om = capturar_open_meteo.map(municipios, hoje=hoje)
    futuros_ow = capturar_openweather.map(municipios)
    resultados = [consolidar(*t) for t in zip(municipios, futuros_om, futuros_ow)]

    suspeitos = [r for r in resultados if r["situacao"] == "suspeito"]
    falhas = [r for r in resultados if r["situacao"] == "falha"]
    for r in suspeitos:
        log.warning(
            "SUSPEITO %s: Open-Meteo %.1f °C, OpenWeatherMap %.1f °C (diferença %.2f °C)",
            r["municipio"], r["temp_open_meteo"], r["temp_openweather"], r["diferenca_temp"],
        )
    for r in falhas:
        log.error("FALHA %s: %s", r["municipio"], r["erro"])

    reprovada = falhas_demais(len(falhas), len(resultados))
    # Grava antes de falhar: a coleta reprovada também precisa de registro.
    gravar_coleta(
        {
            "coleta_run_id": str(runtime.flow_run.id),
            "data_referencia": hoje,
            "status": "falha" if reprovada else "sucesso",
            "total_municipios": len(resultados),
            "total_falhas": len(falhas),
        },
        resultados,
    )

    resumo = f"{len(resultados)} municípios, {len(suspeitos)} suspeitos, {len(falhas)} com falha"
    if reprovada:
        raise RuntimeError(f"Coleta reprovada, mais de 20% de falhas: {resumo}")
    log.info("Coleta concluída: %s", resumo)
    return {"data_referencia": hoje.isoformat(), "resumo": resumo}
