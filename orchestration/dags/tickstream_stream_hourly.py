"""Hourly: fold the last hours of streamed trades into the warehouse.

The producer and sink run continuously (docker compose --profile stream) and land
Parquet in the lake. On BigQuery (prod) the day's trades are loaded first, as a
whole-day shard (trades_YYYYMMDD, load jobs are free); dbt then folds only the
last two hours into fct_trades_minute, reading today's shard alone.

    load_trades ─► dbt_build_trades
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

TARGET = os.environ.get("DBT_TARGET", "dev")


@dag(
    dag_id="tickstream_stream_hourly",
    schedule="5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,  # runs as soon as Airflow starts, even on a fresh container
    default_args={"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["tickstream", "streaming"],
    doc_md=__doc__,
)
def tickstream_stream_hourly():
    load = BashOperator(
        task_id="load_trades",
        bash_command=(
            "cd /opt/tickstream && python -m tickstream.batch.load_bigquery --days 1 --trades-only"
            if TARGET == "prod"
            else "echo 'dev target: dbt reads the Parquet lake directly, nothing to load'"
        ),
    )
    build = BashOperator(
        task_id="dbt_build_trades",
        bash_command=f"cd /opt/tickstream/dbt && dbt --no-use-colors build --target {TARGET} --select stg_trades+",
    )
    load >> build


tickstream_stream_hourly()
