"""Registra os deployments, filas e Automation no Prefect do laboratório."""
import os

from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import WorkPoolCreate
from prefect.events import DeploymentEventTrigger
from prefect.exceptions import ObjectNotFound
from prefect.schedules import Cron

from calango.flows import coleta, indenizacao

POOL = "calango"


def main():
    with get_client(sync_client=True) as client:
        try:
            pool = client.read_work_pool(POOL)
        except ObjectNotFound:
            pool = client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
        if pool.type != "process":
            raise RuntimeError("O pool calango existe, mas não é do tipo process.")
        for fila in ("coleta", "decisoes"):
            try:
                client.read_work_queue_by_name(fila, work_pool_name=POOL)
            except ObjectNotFound:
                client.create_work_queue(fila, work_pool_name=POOL)
    coleta_id = coleta.to_deployment(
        name="diaria", work_pool_name=POOL, work_queue_name="coleta",
        schedule=Cron("0 6 * * *", timezone="America/Sao_Paulo"),
        paused=os.getenv("CALANGO_PAUSAR_AGENDA") == "1",
        job_variables={"working_dir": "/app"},
    ).apply()
    destino = indenizacao.to_deployment(
        name="apos-coleta", work_pool_name=POOL, work_queue_name="decisoes",
        job_variables={"working_dir": "/app"},
        triggers=[DeploymentEventTrigger(
            name="Calango | Indenizar somente após coleta concluída",
            match_related={"prefect.resource.id": f"prefect.deployment.{coleta_id}",
                           "prefect.resource.role": "deployment"},
            expect={"prefect.flow-run.Completed"}, parameters={"origem": "{{ event.resource.id }}"},
        )],
    ).apply()
    print(f"Coleta: {coleta_id} | Decisões: {destino}")


if __name__ == "__main__":
    main()
