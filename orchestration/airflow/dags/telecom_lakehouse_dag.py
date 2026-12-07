"""DAG do Airflow que orquestra o Lakehouse Telecom.

Fluxo diário: sensor de chegada do lote -> bronze -> silver -> gold -> relatório de qualidade.
Cada camada é uma task separada para permitir reprocessamento parcial (clear de uma task só)
e retries independentes. Em produção, a mesma DAG pode disparar o Job do Databricks
(ver databricks.yml) trocando o BashOperator pelo DatabricksRunNowOperator.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import dag, task

PROJECT_DIR = os.getenv("TELECOM_LAKEHOUSE_DIR", "/opt/airflow/telecom-lakehouse-pyspark")
LAKEHOUSE_ROOT = os.getenv("LAKEHOUSE_ROOT", f"{PROJECT_DIR}/lakehouse")
BATCH = "{{ params.batch }}"
CLI = f"cd {PROJECT_DIR} && LAKEHOUSE_ROOT={LAKEHOUSE_ROOT} python -m telecom_lakehouse.pipeline --batch {BATCH}"

default_args = {
    "owner": "gabriel.borges",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=1),
}


@dag(
    dag_id="telecom_lakehouse_medallion",
    description="Pipeline medalhão (bronze/silver/gold) de dados de telecom em PySpark + Delta Lake",
    schedule="0 5 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={"batch": 1},
    tags=["lakehouse", "pyspark", "delta", "telecom"],
)
def telecom_lakehouse_medallion():
    wait_for_batch = FileSensor(
        task_id="wait_for_landing_batch",
        filepath=f"{LAKEHOUSE_ROOT}/landing/usage_events/batch={{{{ '%03d' % params.batch|int }}}}",
        poke_interval=60,
        timeout=60 * 60,
        mode="reschedule",
    )

    bronze = BashOperator(task_id="bronze_ingestion", bash_command=f"{CLI} --layers bronze")
    silver = BashOperator(task_id="silver_transform", bash_command=f"{CLI} --layers silver")
    gold = BashOperator(task_id="gold_models", bash_command=f"{CLI} --layers gold")

    @task
    def dq_report(batch: str) -> dict:
        """Lê a tabela de resultados de Data Quality e falha a DAG se houver checagem crítica reprovada."""
        from pyspark.sql import functions as F

        from telecom_lakehouse.config import get_paths
        from telecom_lakehouse.spark import get_spark

        spark = get_spark("dq-report")
        dq = spark.read.format("delta").load(get_paths(LAKEHOUSE_ROOT).dq)
        summary = {r["status"]: r["count"] for r in dq.groupBy("status").count().collect()}
        failed = dq.filter((F.col("status") == "FAIL") & (F.col("batch_id") == int(batch))).count()
        if failed:
            raise ValueError(f"{failed} checagens críticas falharam no lote {batch}")
        return summary

    wait_for_batch >> bronze >> silver >> gold >> dq_report(batch=BATCH)


telecom_lakehouse_medallion()
