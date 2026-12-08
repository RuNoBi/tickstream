"""Binance trade stream → Kafka (Redpanda).

Subscribes to the combined @trade stream for all symbols, normalises each
message and publishes it to `trades.raw`, keyed by symbol (so one symbol's
trades stay ordered within a partition). Reconnects with backoff; Binance drops
every connection after 24h.

    python -m market_pulse.stream.producer
"""

from __future__ import annotations

import asyncio
import json
import signal
import time

import websockets
from aiokafka import AIOKafkaProducer

from market_pulse.common.config import SYMBOLS, settings
from market_pulse.common.log import get_logger

TOPIC = "trades.raw"
URL = "wss://stream.binance.com:9443/stream?streams=" + "/".join(f"{s.lower()}@trade" for s in SYMBOLS)
log = get_logger("producer")


def normalise(msg: dict) -> dict:
    d = msg["data"]
    return {
        "symbol": d["s"],
        "trade_id": d["t"],
        "price": float(d["p"]),
        "qty": float(d["q"]),
        "trade_time_ms": d["T"],
        "event_time_ms": d["E"],
        "is_buyer_maker": d["m"],
        "ingest_time_ms": int(time.time() * 1000),
    }


async def run(stop: asyncio.Event) -> None:
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        acks="all",
        enable_idempotence=True,
        linger_ms=50,
    )
    await producer.start()
    sent, window = 0, time.monotonic()
    backoff = 1
    try:
        while not stop.is_set():
            try:
                async with websockets.connect(URL, max_size=2**20, ping_interval=20) as ws:
                    log.info("connected", symbols=len(SYMBOLS))
                    backoff = 1
                    async for raw in ws:
                        rec = normalise(json.loads(raw))
                        await producer.send(TOPIC, key=rec["symbol"].encode(), value=json.dumps(rec).encode())
                        sent += 1
                        if (now := time.monotonic()) - window >= 30:
                            log.info("throughput", msgs_per_s=round(sent / (now - window), 1))
                            sent, window = 0, now
                        if stop.is_set():
                            break
            except (websockets.ConnectionClosed, OSError) as e:
                log.warning("disconnected, retrying", error=repr(e), in_s=backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)
    finally:
        await producer.stop()
        log.info("producer stopped")


def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.new_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    loop.run_until_complete(run(stop))


if __name__ == "__main__":
    main()
