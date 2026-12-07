"""Daily: ingest all OLTP Postgres tables into the S3 Delta lake, then build Silver.

One ingestion task per source, generated from config/sources.yml, so adding a
source to the YAML automatically adds a task here (config-driven orchestration).

When every ingestion task has succeeded, one Silver task cleans, de-duplicates
and MERGEs all tables (config/silver.yml). It's one task, not one per table,
because each task starts its own Spark JVM: one start for 9 tables is far
cheaper. Silver skips tables whose landing data did not change.
"""
from datetime import datetime, timedelta

import yaml
from airflow import DAG
from airflow.operators.bash import BashOperator

# Read the source registry at DAG-parse time -> one task per source.
with open("/opt/airflow/config/sources.yml") as f:
    SOURCES = yaml.safe_load(f)["sources"]

with DAG(
    dag_id="oltp_ingestion",
    description="Ingest OLTP Postgres tables into the S3 Delta lake, then build Silver",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",          # run once a day
    catchup=False,              # don't backfill old dates
    max_active_tasks=1,         # ONE task at a time -> RAM safety on this laptop
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["ingestion", "silver", "phase1", "phase2"],
) as dag:
    ingest_tasks = [
        BashOperator(
            task_id=f"ingest_{s['entity']}",
            bash_command=(
                "cd /opt/airflow && "
                f"python -m src.ingestion.run_ingestion --source {s['source_id']}"
            ),
        )
        for s in SOURCES
    ]

    build_silver = BashOperator(
        task_id="build_silver",
        bash_command="cd /opt/airflow && python -m src.silver.run_silver --table all",
    )

    # Silver runs only after ALL ingestion tasks succeed (default trigger rule).
    ingest_tasks >> build_silver
