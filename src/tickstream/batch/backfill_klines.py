"""Backfill 1-minute klines from data.binance.vision (monthly zip archives).

Each archive is checksum-verified (SHA-256), parsed, and written as one Parquet
file, so a rerun overwrites the same file (idempotent) and finished work is skipped:

  monthly  bronze/klines/symbol=<S>/month=<YYYY-MM>/part.parquet
  daily    bronze/klines/symbol=<S>/month=<YYYY-MM>/part-day-<DD>.parquet

Binance publishes a month's archive a few days after it ends, so the daily job
loads daily archives for the current month; once the monthly file lands, the
daily parts for that month are removed. Downstream dedupes on (symbol, open_time).

    python -m tickstream.batch.backfill_klines --start 2021-01 --end 2026-10   # history
    python -m tickstream.batch.backfill_klines --days 3                         # daily job
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import io
import time
import zipfile
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from tickstream.batch.klines import parse_kline_csv
from tickstream.common.config import SYMBOLS
from tickstream.common.log import get_logger
from tickstream.common.storage import delete_glob, exists, write_parquet

BASE = "https://data.binance.vision/data/spot"
log = get_logger("backfill")


@dataclass
class Result:
    symbol: str
    period: str
    rows: int = 0
    status: str = "ok"  # ok | skipped | missing | error


def months(start: str, end: str) -> list[str]:
    y, m = map(int, start.split("-"))
    ey, em = map(int, end.split("-"))
    out = []
    while (y, m) <= (ey, em):
        out.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


class ChecksumError(Exception):
    pass


@retry(
    retry=retry_if_exception_type((httpx.TransportError, ChecksumError)),
    stop=stop_after_attempt(4),
    wait=wait_exponential(min=1, max=20),
    reraise=True,
)
async def _download(client: httpx.AsyncClient, url: str) -> bytes | None:
    r = await client.get(url)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    body = r.content
    c = await client.get(url + ".CHECKSUM")
    if c.status_code == 200:
        expected = c.text.split()[0]
        if hashlib.sha256(body).hexdigest() != expected:
            raise ChecksumError(url)
    return body


async def backfill_one(
    client: httpx.AsyncClient, sem: asyncio.Semaphore, symbol: str, period: str, force: bool
) -> Result:
    """`period` is YYYY-MM (monthly archive) or YYYY-MM-DD (daily archive)."""
    daily = len(period) == 10
    month = period[:7]
    part = f"part-day-{period[8:]}.parquet" if daily else "part.parquet"
    rel = f"bronze/klines/symbol={symbol}/month={month}/{part}"
    if not force and (exists(rel) or (daily and exists(f"bronze/klines/symbol={symbol}/month={month}/part.parquet"))):
        return Result(symbol, period, status="skipped")
    name = f"{symbol}-1m-{period}"
    url = f"{BASE}/{'daily' if daily else 'monthly'}/klines/{symbol}/1m/{name}.zip"
    async with sem:
        try:
            body = await _download(client, url)
            if body is None:
                return Result(symbol, period, status="missing")
            with zipfile.ZipFile(io.BytesIO(body)) as z:
                raw = z.read(f"{name}.csv")
            table = await asyncio.to_thread(parse_kline_csv, raw, symbol, f"{name}.zip")
            await asyncio.to_thread(write_parquet, table, rel)
            if not daily:  # the month is complete: drop the provisional daily parts
                await asyncio.to_thread(delete_glob, f"bronze/klines/symbol={symbol}/month={month}/part-day-*.parquet")
            return Result(symbol, period, rows=table.num_rows)
        except Exception as e:  # keep going; report at the end
            log.error("failed", symbol=symbol, period=period, error=repr(e))
            return Result(symbol, period, status="error")


def recent_days(n: int, today: date | None = None, whole_months: bool = False) -> list[str]:
    """The last n complete UTC days, oldest first.

    With whole_months, reach back to the 1st of the oldest day's month, so every
    month touched is complete — needed where the lake starts empty (a CI runner),
    because the warehouse reloads a month shard as a whole.
    """
    today = today or datetime.now(UTC).date()
    if whole_months:
        n = (today - (today - timedelta(days=n)).replace(day=1)).days
    return [(today - timedelta(days=k)).isoformat() for k in range(n, 0, -1)]


async def run(symbols: list[str], periods: list[str], concurrency: int, force: bool) -> list[Result]:
    sem = asyncio.Semaphore(concurrency)
    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
        tasks = [backfill_one(client, sem, s, p, force) for s in symbols for p in periods]
        results = []
        for i, fut in enumerate(asyncio.as_completed(tasks), 1):
            r = await fut
            results.append(r)
            if r.status == "ok":
                log.info("loaded", n=f"{i}/{len(tasks)}", symbol=r.symbol, month=r.period, rows=r.rows)
        return results


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--start", default="2021-01")
    p.add_argument("--end", default="2026-10")
    p.add_argument("--days", type=int, help="load the last N daily archives instead of months")
    p.add_argument("--whole-months", action="store_true", help="with --days: extend back to the 1st of the month")
    p.add_argument("--symbols", nargs="*", default=SYMBOLS)
    p.add_argument("--concurrency", type=int, default=8)
    p.add_argument("--force", action="store_true")
    a = p.parse_args()

    t0 = time.perf_counter()
    periods = recent_days(a.days, whole_months=a.whole_months) if a.days else months(a.start, a.end)
    results = asyncio.run(run(a.symbols, periods, a.concurrency, a.force))
    by = {s: [r for r in results if r.status == s] for s in ("ok", "skipped", "missing", "error")}
    log.info(
        "backfill finished",
        rows=sum(r.rows for r in by["ok"]),
        loaded=len(by["ok"]),
        skipped=len(by["skipped"]),
        missing=len(by["missing"]),
        errors=len(by["error"]),
        seconds=round(time.perf_counter() - t0, 1),
    )
    if by["error"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
