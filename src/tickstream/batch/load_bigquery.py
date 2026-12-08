"""Load the bronze Parquet lake into BigQuery raw tables.

Built to run on the BigQuery **sandbox** (no billing account), which allows load
jobs and DDL but not DML, Cloud Storage, or partitions older than 60 days. So:

  * files are uploaded straight from the lake (local folder) — no GCS staging
  * raw data is sharded by period, one table per month / day:
        tickstream_raw.klines_YYYYMM     tickstream_raw.trades_YYYYMMDD
    and each load uses WRITE_TRUNCATE on its shard — idempotent without DELETE
  * dbt reads the shards through wildcard tables (klines_*, trades_*)

    python -m tickstream.batch.load_bigquery --months 2021-01:2026-11   # history
    python -m tickstream.batch.load_bigquery --days 3                   # daily job
"""

from __future__ import annotations

import argparse
import io
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from tickstream.batch.backfill_klines import months
from tickstream.common.config import settings
from tickstream.common.log import get_logger

log = get_logger("load_bigquery")


def _lake() -> Path:
    root = settings.storage_root
    if root.startswith("gs://"):
        raise SystemExit("This loader uploads from a local lake; set STORAGE_ROOT to a folder.")
    return Path(root)


def ensure_dataset(client: bigquery.Client) -> str:
    # Terraform owns the datasets; the pipeline identity may only read and write
    # tables in them, so look before trying to create.
    try:
        return client.get_dataset(f"{client.project}.{settings.bq_dataset_raw}").dataset_id
    except NotFound:
        pass
    ds = bigquery.Dataset(f"{client.project}.{settings.bq_dataset_raw}")
    ds.location = "asia-southeast1"
    ds.description = "Raw landing tables, sharded by month (klines) and day (trades)."
    client.create_dataset(ds, exists_ok=True)
    return ds.dataset_id


def _upload(client: bigquery.Client, df: pl.DataFrame, table: str, cluster: list[str]) -> int:
    buf = io.BytesIO()
    df.write_parquet(buf, compression="zstd")
    buf.seek(0)
    job = client.load_table_from_file(
        buf,
        table,
        job_config=bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            clustering_fields=cluster,
        ),
    )
    job.result()
    return job.output_rows or 0


def load_klines_month(client: bigquery.Client, month: str) -> int:
    files = sorted(_lake().glob(f"bronze/klines/symbol=*/month={month}/*.parquet"))
    if not files:
        log.warning("no kline files", month=month)
        return 0
    df = pl.concat([pl.read_parquet(f) for f in files], how="vertical_relaxed")
    # The sandbox caps storage at 10 GB. The full archive path in source_file is
    # ~35 bytes x 62M rows, so it is shortened to the archive kind ("monthly" or
    # "daily-DD"). stg_klines' dedupe (shorter name wins) still prefers monthly.
    df = df.with_columns(
        pl.when(pl.col("source_file").str.contains(r"-\d{4}-\d{2}-\d{2}\.zip$"))
        .then(pl.lit("daily-") + pl.col("source_file").str.extract(r"-(\d{2})\.zip$"))
        .otherwise(pl.lit("monthly"))
        .alias("source_file")
    )
    table = f"{client.project}.{settings.bq_dataset_raw}.klines_{month.replace('-', '')}"
    rows = _upload(client, df, table, ["symbol", "open_time"])
    log.info("loaded klines", month=month, files=len(files), rows=rows)
    return rows


def load_trades_day(client: bigquery.Client, day: str) -> int:
    files = sorted(_lake().glob(f"bronze/trades/date={day}/hour=*/*.parquet"))
    if not files:
        return 0
    df = pl.concat([pl.read_parquet(f) for f in files], how="vertical_relaxed")
    table = f"{client.project}.{settings.bq_dataset_raw}.trades_{day.replace('-', '')}"
    rows = _upload(client, df, table, ["symbol", "trade_time"])
    log.info("loaded trades", day=day, files=len(files), rows=rows)
    return rows


def keep_alive(client: bigquery.Client, days: int = 59) -> int:
    """Push back every raw table's expiry. The sandbox expires tables 60 days after
    they are written, and history shards are never rewritten; updating the expiry
    is a free metadata call, so the daily job keeps the whole history alive."""
    until = datetime.now(UTC) + timedelta(days=days)
    n = 0
    for item in client.list_tables(f"{client.project}.{settings.bq_dataset_raw}"):
        table = client.get_table(item.reference)
        if table.expires is None or table.expires < until - timedelta(days=1):
            table.expires = until
            client.update_table(table, ["expires"])
            n += 1
    log.info("expiry extended", tables=n, until=until.date().isoformat())
    return n


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=int, help="reload the months and days touching the last N days")
    p.add_argument("--months", help="START:END, e.g. 2021-01:2026-11")
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--keep-alive", action="store_true", help="extend the expiry of every raw table (sandbox)")
    a = p.parse_args()

    client = bigquery.Client(project=settings.gcp_project or None)
    ensure_dataset(client)
    t0 = time.perf_counter()

    month_list: list[str] = []
    day_list: list[str] = []
    if a.months:
        start, end = a.months.split(":")
        month_list = months(start, end)
    if a.days:
        today = datetime.now(UTC).date()
        day_list = [(today - timedelta(days=k)).isoformat() for k in range(a.days, -1, -1)]
        month_list = sorted(set(month_list) | {d[:7] for d in day_list})

    total = 0
    with ThreadPoolExecutor(a.workers) as pool:
        futs = [pool.submit(load_klines_month, client, m) for m in month_list]
        futs += [pool.submit(load_trades_day, client, d) for d in day_list]
        for f in as_completed(futs):
            total += f.result()
    if a.keep_alive:
        keep_alive(client)
    log.info("load finished", rows=total, months=len(month_list), days=len(day_list),
             seconds=round(time.perf_counter() - t0, 1))  # fmt: skip


if __name__ == "__main__":
    try:
        main()
    except NotFound as e:
        raise SystemExit(f"BigQuery resource not found: {e}") from e
