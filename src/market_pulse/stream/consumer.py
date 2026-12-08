"""Kafka → bronze Parquet sink (micro-batches).

Buffers trades and flushes every FLUSH_SECONDS or FLUSH_ROWS to
    bronze/trades/date=YYYY-MM-DD/hour=HH/part-<first offset per partition>.parquet
Offsets are committed only after the file is written → at-least-once delivery.
A replay rewrites the same file name, and duplicates are removed downstream on
(symbol, trade_id), so the pipeline is effectively exactly-once.

    python -m market_pulse.stream.consumer
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import signal
import time
from collections import defaultdict
from datetime import UTC, datetime

import pyarrow as pa
from aiokafka import AIOKafkaConsumer

from market_pulse.common.config import settings
from market_pulse.common.log import get_logger
from market_pulse.common.storage import write_parquet

TOPIC = "trades.raw"
FLUSH_SECONDS = 60
FLUSH_ROWS = 200_000
log = get_logger("consumer")

SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("trade_id", pa.int64()),
        ("price", pa.float64()),
        ("qty", pa.float64()),
        ("trade_time", pa.timestamp("ms", tz="UTC")),
        ("event_time", pa.timestamp("ms", tz="UTC")),
        ("ingest_time", pa.timestamp("ms", tz="UTC")),
        ("is_buyer_maker", pa.bool_()),
        ("kafka_partition", pa.int32()),
        ("kafka_offset", pa.int64()),
    ]
)


def to_table(rows: list[dict]) -> pa.Table:
    cols = defaultdict(list)
    for r in rows:
        for k in ("symbol", "trade_id", "price", "qty", "is_buyer_maker", "kafka_partition", "kafka_offset"):
            cols[k].append(r[k])
        cols["trade_time"].append(r["trade_time_ms"])
        cols["event_time"].append(r["event_time_ms"])
        cols["ingest_time"].append(r["ingest_time_ms"])
    return pa.table({f.name: pa.array(cols[f.name], type=f.type) for f in SCHEMA}, schema=SCHEMA)


def flush(rows: list[dict]) -> int:
    """Write rows grouped by trade hour. Returns files written."""
    by_hour: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        by_hour[datetime.fromtimestamp(r["trade_time_ms"] / 1000, UTC).strftime("%Y-%m-%d/%H")].append(r)
    for hour, hrows in by_hour.items():
        date, hh = hour.split("/")
        firsts = sorted({(r["kafka_partition"], r["kafka_offset"]) for r in hrows})
        tag = hashlib.sha1(json.dumps(firsts[:1] + firsts[-1:]).encode()).hexdigest()[:12]
        write_parquet(to_table(hrows), f"bronze/trades/date={date}/hour={hh}/part-{tag}.parquet")
    return len(by_hour)


async def run(stop: asyncio.Event) -> None:
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id="bronze-sink",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    buf: list[dict] = []
    last = time.monotonic()
    try:
        while not stop.is_set():
            batch = await consumer.getmany(timeout_ms=1000, max_records=10_000)
            for tp, msgs in batch.items():
                for m in msgs:
                    rec = json.loads(m.value)
                    rec["kafka_partition"], rec["kafka_offset"] = tp.partition, m.offset
                    buf.append(rec)
            if buf and (len(buf) >= FLUSH_ROWS or time.monotonic() - last >= FLUSH_SECONDS):
                files = await asyncio.to_thread(flush, buf)
                await consumer.commit()
                log.info("flushed", rows=len(buf), files=files)
                buf, last = [], time.monotonic()
        if buf:
            await asyncio.to_thread(flush, buf)
            await consumer.commit()
            log.info("final flush", rows=len(buf))
    finally:
        await consumer.stop()


def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.new_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    loop.run_until_complete(run(stop))


if __name__ == "__main__":
    main()
