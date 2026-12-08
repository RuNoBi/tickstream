"""Seed the lake for CI and the docs site: an empty trades source (so the stream models
compile and run) and synthetic USD/THB for Jan 2024 (the real feed needs a BOT API key).
Run after landing one month of klines:

    python -m tickstream.batch.backfill_klines --symbols BTCUSDT ETHUSDT SOLUSDT --start 2024-01 --end 2024-01
    python scripts/ci_slice.py data
"""

from __future__ import annotations

import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from tickstream.batch.bot_fx import SCHEMA as FX
from tickstream.stream.consumer import SCHEMA as TRADES

root = Path(sys.argv[1] if len(sys.argv) > 1 else "data")

trades = root / "bronze" / "trades"
trades.mkdir(parents=True, exist_ok=True)
pq.write_table(TRADES.empty_table(), trades / "empty.parquet")

days = [d for d in (date(2023, 12, 29) + timedelta(i) for i in range(40)) if d.weekday() < 5]
n, now = len(days), datetime.now(UTC)
fx = pa.table(
    {
        "period": days,
        "currency": ["USD"] * n,
        "buying_sight": [34.9] * n,
        "buying_transfer": [35.0] * n,
        "selling": [35.2] * n,
        "mid_rate": [35.1] * n,
        "ingested_at": [now] * n,
    },
    schema=FX,
)
out = root / "bronze" / "fx" / "usd_thb" / "month=2024-01"
out.mkdir(parents=True, exist_ok=True)
pq.write_table(fx, out / "part.parquet")
print(f"seeded {trades} and {out}")
