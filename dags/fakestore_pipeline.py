"""Pipeline FakeStore -> Postgres (camada bronze) - Atividade 02 (Airflow distribuido).

- TaskFlow API (@dag/@task); dependencias pela CHAMADA das funcoes (sem operadores de bitshift).
- 3 extracoes independentes e paralelas: users, products, carts.
- Cada extracao grava direto no Postgres de dados (bronze: JSON + carga_ts + run_id)
  e retorna via XCom (return) apenas metadados pequenos.
- `sleep_segundos` (param, default 20) simula o tempo de processamento.
"""
from __future__ import annotations

import json
import time

import pendulum
import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, dag, task

API_BASE = "https://fakestoreapi.com"
CONN_ID = "fakestore_dw"


def _ddl(hook: PostgresHook, sql: str) -> None:
    """DDL idempotente e SEGURO sob concorrencia: CREATE ... IF NOT EXISTS sozinho sofre
    corrida no catalogo do Postgres (UniqueViolation) quando varias runs rodam juntas.
    O advisory lock transacional serializa o DDL (liberado no commit)."""
    hook.run("SELECT pg_advisory_xact_lock(727274);\n" + sql)


def _extrair_e_gravar(entidade: str, run_id: str, sleep_segundos: int) -> dict:
    """GET na FakeStore API -> simula processamento -> grava na camada bronze."""
    resp = requests.get(f"{API_BASE}/{entidade}", timeout=30)
    resp.raise_for_status()
    registros = resp.json()

    time.sleep(sleep_segundos)  # simula tempo de processamento

    hook = PostgresHook(postgres_conn_id=CONN_ID)
    tabela = f"bronze.{entidade}_raw"
    # idempotente: cria schema/tabela se nao existirem
    _ddl(
        hook,
        f"""
        CREATE SCHEMA IF NOT EXISTS bronze;
        CREATE TABLE IF NOT EXISTS {tabela} (
            id          BIGSERIAL PRIMARY KEY,
            run_id      TEXT        NOT NULL,
            carga_ts    TIMESTAMPTZ NOT NULL DEFAULT now(),
            payload     JSONB       NOT NULL
        );
        """
    )
    # retry/reexecucao do mesmo run_id nao duplica dados
    hook.run(f"DELETE FROM {tabela} WHERE run_id = %s", parameters=(run_id,))
    hook.insert_rows(
        table=tabela,
        rows=[(run_id, json.dumps(r)) for r in registros],
        target_fields=["run_id", "payload"],
    )
    # XCom: somente metadados pequenos
    return {"entidade": entidade, "registros": len(registros)}


@dag(
    dag_id="fakestore_pipeline",
    schedule="0 6 * * *",  # diario as 06:00 (America/Sao_Paulo)
    start_date=pendulum.datetime(2025, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=10,  # permite o pico simultaneo (>= 5 runs)
    max_active_tasks=32,
    default_args={"retries": 2, "retry_delay": pendulum.duration(seconds=5)},
    params={
        "sleep_segundos": Param(20, type="integer", minimum=0, description="Simula processamento por task de extracao"),
    },
    tags=["atividade-02", "fakestore", "celery"],
)
def fakestore_pipeline():
    @task
    def extract_users(run_id: str, params: dict) -> dict:
        return _extrair_e_gravar("users", run_id, int(params["sleep_segundos"]))

    @task
    def extract_products(run_id: str, params: dict) -> dict:
        return _extrair_e_gravar("products", run_id, int(params["sleep_segundos"]))

    @task
    def extract_carts(run_id: str, params: dict) -> dict:
        return _extrair_e_gravar("carts", run_id, int(params["sleep_segundos"]))

    @task
    def resumo_carga(users: dict, products: dict, carts: dict, run_id: str) -> dict:
        """Consolida os 3 retornos (silver.resumo_carga). Dependencia vem da chamada."""
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        _ddl(
            hook,
            """
            CREATE SCHEMA IF NOT EXISTS silver;
            CREATE TABLE IF NOT EXISTS silver.resumo_carga (
                run_id     TEXT PRIMARY KEY,
                carga_ts   TIMESTAMPTZ NOT NULL DEFAULT now(),
                users      INT NOT NULL,
                products   INT NOT NULL,
                carts      INT NOT NULL
            );
            """
        )
        hook.run(
            """
            INSERT INTO silver.resumo_carga (run_id, users, products, carts)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (run_id) DO UPDATE
              SET users = EXCLUDED.users, products = EXCLUDED.products,
                  carts = EXCLUDED.carts, carga_ts = now()
            """,
            parameters=(run_id, users["registros"], products["registros"], carts["registros"]),
        )
        return {"run_id": run_id, "total": users["registros"] + products["registros"] + carts["registros"]}

    # As 3 extracoes nao dependem entre si (paralelas); resumo_carga depende das 3.
    resumo_carga(extract_users(), extract_products(), extract_carts())


fakestore_pipeline()
