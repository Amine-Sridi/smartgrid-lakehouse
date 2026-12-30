"""Chaîne batch de la couche Lambda.

ingestion -> silver -> gold -> contrôles -> prévision -> publication -> entretien
Les vues batch ne sont publiées, et l'horizon n'avance, que si les contrôles bloquants passent.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="smartgrid_batch",
    description="Bronze, Silver, Gold, contrôles, prévision, publication",
    start_date=datetime(2026, 1, 1),
    schedule="*/30 * * * *",      # une journée simulée dure environ 3 minutes
    catchup=False,
    max_active_runs=1,            # deux passages simultanés se disputeraient les mêmes tables
    default_args=dict(retries=1, retry_delay=timedelta(minutes=1), execution_timeout=timedelta(minutes=20)),
    tags=["smartgrid"],
) as dag:
    def job(name: str) -> BashOperator:
        return BashOperator(task_id=name, bash_command=f"cd /opt/jobs && spark-submit {name}.py")

    check, forecast, publish = job("quality_checks"), job("forecast"), job("publish_views")
    job("bronze_ingest") >> job("silver_clean") >> job("gold_build") >> check >> forecast >> publish >> job("maintenance")
