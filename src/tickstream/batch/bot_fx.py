"""Land the Bank of Thailand's daily USD/THB rate into the lake.

Source: BOT API, "Daily Weighted-average Interbank Exchange Rate - THB / USD"
(https://portal.api.bot.or.th, product "Exchange Rates"). Published every Thai
business day at 18:00 Bangkok time; no rows for weekends or bank holidays — the
warehouse forward-fills those, since crypto trades every day.

The API serves at most 31 days per request, so data is fetched one calendar month
at a time and written one Parquet file per month (rewritten on rerun):

    bronze/fx/usd_thb/month=YYYY-MM/part.parquet

The history is landed once; the daily job then refetches only the last ~45 days
(BOT can revise recent days), and the warehouse loader merges them into the
history it already holds.

    python -m tickstream.batch.bot_fx                 # full history, 2020-12-01 → today
    python -m tickstream.batch.bot_fx --days 45       # daily refresh: 2 requests
"""

from __future__ import annotations

import argparse
import time
from datetime import UTC, date, datetime, timedelta

import httpx
import pyarrow as pa
from tenacity import retry, retry_if_exception, stop_after_attempt, wait_exponential

from tickstream.common.config import settings
from tickstream.common.log import get_logger
from tickstream.common.storage import write_parquet

log = get_logger("bot_fx")

URL = "https://gateway.api.bot.or.th/Stat-ExchangeRate/v2/DAILY_AVG_EXG_RATE/"
# Starts before the first crypto day so 2021-01-01 (a bank holiday) can be filled.
DEFAULT_START = "2020-12-01"

SCHEMA = pa.schema(
    [
        ("period", pa.date32()),
        ("currency", pa.string()),
        ("buying_sight", pa.float64()),
        ("buying_transfer", pa.float64()),
        ("selling", pa.float64()),
        ("mid_rate", pa.float64()),
        ("ingested_at", pa.timestamp("ms", tz="UTC")),
    ]
)


def _num(v: str | None) -> float | None:
    return float(v) if v not in (None, "") else None


def parse(payload: dict, ingested_at: datetime | None = None) -> pa.Table:
    """Turn a DAILY_AVG_EXG_RATE response into typed rows (numbers arrive as strings)."""
    rows = payload["result"]["data"]["data_detail"]
    now = ingested_at or datetime.now(UTC)
    cols: dict[str, list] = {f.name: [] for f in SCHEMA}
    for r in rows:
        if not r.get("period") or _num(r.get("mid_rate")) is None:
            continue  # BOT sometimes returns an empty placeholder row
        cols["period"].append(date.fromisoformat(r["period"]))
        cols["currency"].append(r["currency_id"].strip())
        cols["buying_sight"].append(_num(r.get("buying_sight")))
        cols["buying_transfer"].append(_num(r.get("buying_transfer")))
        cols["selling"].append(_num(r.get("selling")))
        cols["mid_rate"].append(_num(r["mid_rate"]))
        cols["ingested_at"].append(now)
    return pa.table(cols, schema=SCHEMA).sort_by("period")


def _retryable(e: BaseException) -> bool:
    if isinstance(e, httpx.HTTPStatusError):
        return e.response.status_code == 429 or e.response.status_code >= 500
    return isinstance(e, httpx.TransportError)


@retry(retry=retry_if_exception(_retryable), stop=stop_after_attempt(5), wait=wait_exponential(1, max=30), reraise=True)
def fetch(client: httpx.Client, start: date, end: date, currency: str = "USD") -> pa.Table:
    r = client.get(
        URL,
        params={"start_period": start.isoformat(), "end_period": end.isoformat(), "currency": currency},
        headers={"Authorization": settings.bot_api_key, "Accept": "application/json"},
    )
    if r.status_code in (401, 403):
        raise SystemExit(f"BOT API refused the key ({r.status_code}). Check BOT_API_KEY and that the app is approved.")
    r.raise_for_status()
    return parse(r.json())


def month_windows(start: date, end: date) -> list[tuple[date, date]]:
    """Whole calendar months from start's month to end's (each ≤ 31 days)."""
    out = []
    m = start.replace(day=1)
    while m <= end:
        nxt = (m + timedelta(days=32)).replace(day=1)
        out.append((m, min(nxt - timedelta(days=1), end)))
        m = nxt
    return out


def run(start: date, end: date) -> int:
    if not settings.bot_api_key:
        raise SystemExit("BOT_API_KEY is not set (add it to .env).")
    total = 0
    with httpx.Client(timeout=30) as client:
        for lo, hi in month_windows(start, end):
            table = fetch(client, lo, hi)
            if table.num_rows == 0:
                continue  # e.g. the 1st of a month before 18:00 Bangkok time
            write_parquet(table, f"bronze/fx/usd_thb/month={lo:%Y-%m}/part.parquet")
            total += table.num_rows
            time.sleep(0.2)  # be polite to a public API
    log.info("landed fx", months=len(month_windows(start, end)), rows=total)
    return total


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--start", default=DEFAULT_START)
    p.add_argument("--end", default=None, help="default: today (UTC)")
    p.add_argument("--days", type=int, help="only the last N days (daily refresh)")
    a = p.parse_args()
    t0 = time.perf_counter()
    end = date.fromisoformat(a.end) if a.end else datetime.now(UTC).date()
    start = end - timedelta(days=a.days) if a.days else date.fromisoformat(a.start)
    rows = run(start, end)
    log.info("fx finished", rows=rows, seconds=round(time.perf_counter() - t0, 1))


if __name__ == "__main__":
    main()
