import logging
import os
import time
from contextlib import closing
from datetime import timedelta

import pendulum
import psycopg2
import requests
from airflow.decorators import dag, task
from psycopg2.extras import Json, execute_values

logger = logging.getLogger(__name__)


@dag(
    dag_id="marketplace",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=5,
    max_active_tasks=20,
    is_paused_upon_creation=True,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=15)},
    tags=["fakestore", "celery"],
)
def marketplace():
    @task
    def preparar_banco():
        # Preparar a área de ingestão e serializar o DDL entre execuções simultâneas.
        with closing(psycopg2.connect(os.environ["MARKETPLACE_DSN"])) as connection:
            with connection, connection.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_xact_lock(2102)")
                cursor.execute("CREATE SCHEMA IF NOT EXISTS marketplace")
                cursor.execute("""
                    CREATE TABLE IF NOT EXISTS marketplace.captura (
                        recurso text NOT NULL,
                        run_id text NOT NULL,
                        id bigint NOT NULL,
                        payload jsonb NOT NULL,
                        PRIMARY KEY (recurso, run_id, id)
                    )
                """)

    @task(execution_timeout=timedelta(minutes=2))
    def capturar(recurso, **context):
        # Aplicar a espera somente quando solicitada na configuração da execução.
        run = context["dag_run"]
        atraso = int(run.conf.get("atraso_segundos", 0))
        if not 0 <= atraso <= 60:
            raise ValueError("atraso_segundos deve estar entre 0 e 60")
        time.sleep(atraso)

        # Consultar o endpoint e validar a lista antes de abrir a transação.
        base_url = os.environ["FAKESTORE_BASE_URL"].rstrip("/")
        response = requests.get(f"{base_url}/{recurso}", timeout=(5, 20))
        response.raise_for_status()
        registros = response.json()
        if not isinstance(registros, list):
            raise ValueError(f"Esperava-se uma lista em /{recurso}")
        linhas = [(recurso, run.run_id, item["id"], Json(item)) for item in registros]

        # Gravar o lote por execução e permitir reprocessar a mesma chave sem duplicação.
        with closing(psycopg2.connect(os.environ["MARKETPLACE_DSN"])) as connection:
            with connection, connection.cursor() as cursor:
                execute_values(cursor, """
                    INSERT INTO marketplace.captura (recurso, run_id, id, payload)
                    VALUES %s
                    ON CONFLICT (recurso, run_id, id)
                    DO UPDATE SET payload = EXCLUDED.payload
                """, linhas)
        return {"recurso": recurso, "registros": len(linhas)}

    @task
    def resumir(usuarios, produtos, carrinhos):
        # Consolidar somente os contadores retornados pelos XComs.
        resumo = {item["recurso"]: item["registros"] for item in (usuarios, produtos, carrinhos)}
        logger.info("Registros gravados: %s", resumo)
        return resumo

    # Liberar as três capturas juntas após preparar o banco.
    banco = preparar_banco()
    usuarios = capturar.override(task_id="capturar_usuarios")("users")
    produtos = capturar.override(task_id="capturar_produtos")("products")
    carrinhos = capturar.override(task_id="capturar_carrinhos")("carts")
    banco >> [usuarios, produtos, carrinhos]
    resumir(usuarios, produtos, carrinhos)


marketplace()

