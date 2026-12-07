"""Hourly fake shop activity in the source Postgres DB.

Kept as its OWN DAG (not a task inside oltp_ingestion) on purpose:
the simulator plays the role of "the business", the ingestion DAG plays
"the data team". In real life those are independent systems, so the
ingestion pipeline must not depend on the simulator to work.

Each run: ~20 new orders, lifecycle moves, reviews, a few address changes.
It is paused at creation; switch it On in the UI when you want live data.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="oltp_simulator",
    description="Simulate live shop activity in the OLTP source DB",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["simulator", "phase1"],
) as dag:
    BashOperator(
        task_id="simulate_activity",
        bash_command="cd /opt/airflow && python -m src.simulator.activity --orders 20",
    )
