"""Hourly: fold the last hours of streamed trades into the warehouse.

The producer and sink run continuously (docker compose --profile stream);
this DAG only models what they landed.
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
    default_args={"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["tickstream", "streaming"],
    doc_md=__doc__,
)
def tickstream_stream_hourly():
    BashOperator(
        task_id="dbt_build_trades",
        bash_command=f"cd /opt/tickstream/dbt && dbt --no-use-colors build --target {TARGET} --select stg_trades+",
    )


tickstream_stream_hourly()
