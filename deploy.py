"""Registra deployments, limite de chamadas e Automation. Pode rodar mais de uma vez.

    docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py
"""

from pathlib import Path

from prefect import flow, get_client
from prefect.automations import Automation
from prefect.client.schemas.actions import (
    GlobalConcurrencyLimitCreate,
    GlobalConcurrencyLimitUpdate,
)
from prefect.events.actions import RunDeployment
from prefect.events.schemas.automations import EventTrigger, Posture
from prefect.exceptions import ObjectNotFound
from prefect.schedules import Cron

POOL = "calango-agro"
RAIZ = str(Path(__file__).parent)   # /opt/prefect, igual nos workers


def registrar(entrypoint: str, **opcoes):
    return flow.from_source(source=RAIZ, entrypoint=entrypoint).deploy(
        work_pool_name=POOL, tags=["calango-agro"], ignore_warnings=True, **opcoes
    )


def criar_limite_openweather() -> None:
    # No máximo 60 chamadas no primeiro minuto (30 + 30) e 30/min depois.
    nome, limite, reposicao = "openweathermap", 30, 0.5
    with get_client(sync_client=True) as client:
        try:
            client.read_global_concurrency_limit_by_name(nome)
        except ObjectNotFound:
            client.create_global_concurrency_limit(GlobalConcurrencyLimitCreate(
                name=nome, limit=limite, slot_decay_per_second=reposicao))
        else:
            client.update_global_concurrency_limit(nome, GlobalConcurrencyLimitUpdate(
                limit=limite, slot_decay_per_second=reposicao))


def criar_automation(id_coleta, id_indenizacao) -> None:
    with get_client(sync_client=True) as client:
        flow_id = client.read_deployment(id_coleta).flow_id
    definicao = dict(
        name="Coleta concluída dispara indenização",
        description="Só o estado Completed da coleta dispara a indenização.",
        trigger=EventTrigger(
            match={"prefect.resource.id": "prefect.flow-run.*"},
            match_related={
                "prefect.resource.id": f"prefect.flow.{flow_id}",
                "prefect.resource.role": "flow",
            },
            expect={"prefect.flow-run.Completed"},
            for_each={"prefect.resource.id"},
            posture=Posture.Reactive,
            threshold=1,
            within=0,
        ),
        actions=[RunDeployment(
            source="selected",
            deployment_id=id_indenizacao,
            parameters={"coleta_run_id": {
                "__prefect_kind": "jinja", "template": "{{ flow_run.id }}"}},
        )],
    )
    try:
        existente = Automation.read(name=definicao["name"])
    except ValueError:
        Automation(**definicao).create()
    else:
        Automation(id=existente.id, **definicao).update()


if __name__ == "__main__":
    criar_limite_openweather()
    id_coleta = registrar(
        "flows/coleta.py:coleta_climatica",
        name="coleta-diaria",
        schedule=Cron("0 6 * * *", timezone="America/Sao_Paulo"),
        concurrency_limit=1,   # duas coletas nunca rodam ao mesmo tempo
    )
    id_indenizacao = registrar("flows/indenizacao.py:indenizacao", name="indenizacao-diaria")
    criar_automation(id_coleta, id_indenizacao)
    print("Deployments e Automation registrados: http://localhost:4200/deployments")
