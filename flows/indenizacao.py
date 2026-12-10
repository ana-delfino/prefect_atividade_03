"""Pipeline 2: decide indenizações e alertas. Disparado por uma Automation."""

from prefect import flow, get_run_logger, runtime, task

from flows import auditoria
from flows.carteira import ler_apolices
from flows.regras import decidir


@task(retries=3, retry_delay_seconds=10)
def ler_coleta(coleta_run_id: str) -> tuple[dict, list[dict]]:
    coleta = auditoria.buscar_coleta(coleta_run_id)
    if coleta is None:
        raise ValueError(f"Coleta {coleta_run_id} não encontrada na auditoria")
    return coleta, auditoria.buscar_municipios(coleta_run_id)


@task
def decidir_apolices(apolices: list[dict], municipios: list[dict]) -> list[dict]:
    clima = {(m["municipio"], m["uf"]): m for m in municipios}
    return [a | decidir(a, clima.get((a["municipio"], a["uf"]))) for a in apolices]


@task(retries=3, retry_delay_seconds=10)
def gravar_decisoes(decisoes: list[dict]) -> None:
    auditoria.gravar_decisoes(decisoes)


@flow(name="indenizacao")
def indenizacao(coleta_run_id: str) -> dict:
    """coleta_run_id: id da run da coleta, preenchido pela Automation."""
    log = get_run_logger()
    coleta, municipios = ler_coleta(coleta_run_id)
    # Segunda barreira, além da Automation: coleta reprovada nunca vira pagamento.
    if coleta["status"] != "sucesso":
        raise RuntimeError("A coleta informada não terminou com sucesso")

    data = coleta["data_referencia"]
    decisoes = [
        d | {
            "coleta_run_id": coleta_run_id,
            "data_referencia": data,
            "indenizacao_run_id": str(runtime.flow_run.id),
        }
        for d in decidir_apolices(ler_apolices(), municipios)
    ]
    gravar_decisoes(decisoes)

    grupos = {k: [d for d in decisoes if d["decisao"] == k]
              for k in ("indenizacao", "alerta", "conferencia_manual", "sem_acao")}
    total = sum(d["valor_indenizacao"] for d in grupos["indenizacao"])

    log.info("INDENIZAÇÕES de %s: %d apólices, total R$ %.2f", data, len(grupos["indenizacao"]), total)
    for d in grupos["indenizacao"]:
        log.info("INDENIZAR %s %s/%s: R$ %.2f (%s)",
                 d["apolice"], d["municipio"], d["cultura"], d["valor_indenizacao"], d["motivo"])
    log.info("ALERTAS: %d apólices", len(grupos["alerta"]))
    for d in grupos["alerta"]:
        log.warning("ALERTA %s %s/%s: %s", d["apolice"], d["municipio"], d["cultura"], d["motivo"])
    log.info("CONFERÊNCIA MANUAL: %d apólices", len(grupos["conferencia_manual"]))
    for d in grupos["conferencia_manual"]:
        log.warning("CONFERIR %s %s/%s: %s", d["apolice"], d["municipio"], d["cultura"], d["motivo"])
    log.info("SEM AÇÃO: %d apólices", len(grupos["sem_acao"]))

    return {"data_referencia": data.isoformat(), **{k: len(v) for k, v in grupos.items()}}
