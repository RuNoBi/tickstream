"""Load bronze Parquet from GCS into BigQuery raw tables (production target).

  klines  ← gs://<bucket>/bronze/klines/symbol=*/month=<M>/*.parquet
  trades  ← gs://<bucket>/bronze/trades/date=<D>/hour=*/*.parquet

Loads are idempotent: each run replaces the affected day/month partition-slice
by deleting it first inside a single BigQuery script, then appending. dbt then
deduplicates on the natural keys.

    python -m tickstream.batch.load_bigquery --days 3          # daily job
    python -m tickstream.batch.load_bigquery --months 2021-01:2026-10   # history
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime, timedelta

from google.cloud import bigquery

from tickstream.batch.backfill_klines import months
from tickstream.common.config import settings
from tickstream.common.log import get_logger

log = get_logger("load_bigquery")

KLINES_SCHEMA = [
    bigquery.SchemaField("symbol", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("open_time", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("open", "FLOAT64"),
    bigquery.SchemaField("high", "FLOAT64"),
    bigquery.SchemaField("low", "FLOAT64"),
    bigquery.SchemaField("close", "FLOAT64"),
    bigquery.SchemaField("volume", "FLOAT64"),
    bigquery.SchemaField("close_time", "TIMESTAMP"),
    bigquery.SchemaField("quote_volume", "FLOAT64"),
    bigquery.SchemaField("trades", "INT64"),
    bigquery.SchemaField("taker_buy_base_volume", "FLOAT64"),
    bigquery.SchemaField("taker_buy_quote_volume", "FLOAT64"),
    bigquery.SchemaField("source_file", "STRING"),
]


def _table(client: bigquery.Client, name: str) -> str:
    return f"{client.project}.{settings.bq_dataset_raw}.{name}"


def ensure_klines_table(client: bigquery.Client) -> None:
    table = bigquery.Table(_table(client, "klines"), schema=KLINES_SCHEMA)
    table.time_partitioning = bigquery.TimePartitioning(field="open_time", type_=bigquery.TimePartitioningType.MONTH)
    table.clustering_fields = ["symbol"]
    client.create_table(table, exists_ok=True)


def load_klines_month(client: bigquery.Client, bucket: str, month: str) -> int:
    """Replace one month of klines (all symbols)."""
    uri = f"{bucket}/bronze/klines/symbol=*/month={month}/*.parquet"
    start = datetime.strptime(month, "%Y-%m").replace(tzinfo=UTC)
    end = (start + timedelta(days=32)).replace(day=1)
    client.query(
        f"delete from `{_table(client, 'klines')}` where open_time >= @s and open_time < @e",
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("s", "TIMESTAMP", start),
                bigquery.ScalarQueryParameter("e", "TIMESTAMP", end),
            ]
        ),
    ).result()
    job = client.load_table_from_uri(
        uri,
        _table(client, "klines"),
        job_config=bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            schema=KLINES_SCHEMA,
        ),
    )
    job.result()
    log.info("loaded klines", month=month, rows=job.output_rows)
    return job.output_rows or 0


def load_trades_day(client: bigquery.Client, bucket: str, day: str) -> int:
    """Replace one day of streamed trades. The table is created by the first load."""
    table = _table(client, "trades")
    start = datetime.fromisoformat(day).replace(tzinfo=UTC)
    try:
        client.query(
            f"delete from `{table}` where trade_time >= @s and trade_time < @e",
            job_config=bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("s", "TIMESTAMP", start),
                    bigquery.ScalarQueryParameter("e", "TIMESTAMP", start + timedelta(days=1)),
                ]
            ),
        ).result()
    except Exception as e:  # first run: table does not exist yet
        log.info("trades table not present yet", error=type(e).__name__)
    cfg = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        time_partitioning=bigquery.TimePartitioning(field="trade_time"),
        clustering_fields=["symbol"],
    )
    try:
        job = client.load_table_from_uri(f"{bucket}/bronze/trades/date={day}/*/*.parquet", table, job_config=cfg)
        job.result()
    except Exception as e:  # no files for that day (stream was off)
        log.warning("no trades loaded", day=day, error=type(e).__name__)
        return 0
    log.info("loaded trades", day=day, rows=job.output_rows)
    return job.output_rows or 0


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=int, help="reload the months/days touching the last N days")
    p.add_argument("--months", help="START:END, e.g. 2021-01:2026-10")
    a = p.parse_args()

    bucket = settings.storage_root
    if not bucket.startswith("gs://"):
        raise SystemExit("STORAGE_ROOT must be gs://<bucket> for the BigQuery load")
    client = bigquery.Client(project=settings.gcp_project or None)
    ensure_klines_table(client)

    if a.months:
        start, end = a.months.split(":")
        for m in months(start, end):
            load_klines_month(client, bucket, m)
    if a.days:
        today = datetime.now(UTC).date()
        days = [(today - timedelta(days=k)).isoformat() for k in range(a.days, -1, -1)]
        for m in sorted({d[:7] for d in days}):
            load_klines_month(client, bucket, m)
        for d in days:
            load_trades_day(client, bucket, d)


if __name__ == "__main__":
    main()
