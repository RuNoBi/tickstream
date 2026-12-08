"""Daily batch: land yesterday's klines, load the warehouse, rebuild and test models.

  land_klines ─┐
               ├─► load_warehouse ─► dbt_build ─► source_freshness
  land_fx ─────┘

Each step is idempotent, so a failed run can simply be cleared and re-run.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

PROJECT = "/opt/tickstream"
DBT = f"cd {PROJECT}/dbt && dbt --no-use-colors"
TARGET = os.environ.get("DBT_TARGET", "dev")

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}


@dag(
    dag_id="tickstream_daily",
    schedule="15 1 * * *",  # 01:15 UTC — Binance publishes daily archives shortly after midnight
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["tickstream", "batch"],
    doc_md=__doc__,
)
def tickstream_daily():
    # Re-pull the last 3 days: cheap, and it heals any day a previous run missed.
    land = BashOperator(
        task_id="land_klines",
        bash_command=f"cd {PROJECT} && python -m tickstream.batch.backfill_klines --days 3",
    )

    # Bank of Thailand USD/THB: the last ~45 days (BOT may revise recent days).
    land_fx = BashOperator(
        task_id="land_fx",
        bash_command=f"cd {PROJECT} && python -m tickstream.batch.bot_fx --days 45",
    )

    load = BashOperator(
        task_id="load_warehouse",
        bash_command=(
            f"cd {PROJECT} && python -m tickstream.batch.load_bigquery --days 3"
            if TARGET == "prod"
            else "echo 'dev target: dbt reads the Parquet lake directly, nothing to load'"
        ),
    )

    build = BashOperator(task_id="dbt_build", bash_command=f"{DBT} build --target {TARGET}")

    freshness = BashOperator(
        task_id="source_freshness",
        bash_command=f"{DBT} source freshness --target {TARGET}",
    )

    [land, land_fx] >> load >> build >> freshness


tickstream_daily()
