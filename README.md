# Tickstream

**A batch + streaming data platform for crypto market data.** Six years of minute-level
prices and a live trade stream for 20 markets, landed in a data lake, modelled in a
warehouse and served to a dashboard.

> Status: **in active development** (Dec 2026). Ingestion is done and measured; the
> warehouse, orchestration and dashboard layers are being built now — see [Roadmap](#roadmap).

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    WS[Binance WebSocket<br/>live trades]
    ARC[data.binance.vision<br/>monthly + daily archives]
    BOT[Bank of Thailand API<br/>USD/THB]
  end

  WS -->|producer| K[(Redpanda / Kafka<br/>trades.raw · 6 partitions)]
  K -->|micro-batch sink| L[(Data lake · Parquet<br/>bronze/trades)]
  ARC -->|async backfill<br/>SHA-256 verified| L2[(Data lake · Parquet<br/>bronze/klines)]
  BOT --> L3[(bronze/fx)]

  L & L2 & L3 --> BQ[(BigQuery<br/>raw → staging → marts)]
  BQ -->|dbt models + tests| M[Marts: OHLCV, returns,<br/>volatility, prices in THB]
  M --> D[Dashboard]

  AF[Airflow] -. schedules .-> ARC & BOT & BQ
  TF[Terraform] -. provisions .-> L & BQ
```

## Numbers so far

| | |
|---|---|
| Historical rows | **62.2M** one-minute candles (20 symbols, Jan 2021 → today) |
| Backfill time | **4.3 min** for 1,398 monthly archives (async, 10 concurrent) |
| Duplicates after load | **0** (checked on `symbol, open_time`) |
| Live stream | ~200 trades/s, **53 ms** median exchange → lake-buffer latency |

## Design decisions

- **Idempotent by construction.** Every archive maps to exactly one Parquet path, so a
  rerun overwrites instead of appending. Finished partitions are skipped.
- **At-least-once streaming, exactly-once results.** The sink commits Kafka offsets only
  after a file is written; replays rewrite the same file name and the warehouse
  deduplicates on `(symbol, trade_id)`.
- **Ordered per symbol.** Trades are keyed by symbol, so each market stays ordered within
  its partition.
- **Source quirks handled in code, covered by tests.** Binance switched spot timestamps
  from milliseconds to microseconds on 2025-01-01; some archives carry a header row.
- **A latency bug, found by measuring.** The first stream run drifted to 8 s behind the
  exchange. Splitting latency by stage showed the exchange was fine and the producer was
  falling behind; gzip compression on the event loop was the cause. Removing it brought
  the median to 53 ms.
- **Least privilege.** Terraform creates separate service accounts: the pipeline can write
  the lake and warehouse; the dashboard can only read the marts.

## Stack

Python 3.11+ (asyncio, httpx, Polars, PyArrow) · Redpanda (Kafka API) · Google Cloud
Storage · BigQuery · dbt · Apache Airflow · Terraform · Docker · GitHub Actions

## Run it locally

```bash
python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"
cp .env.example .env

# History: 1-minute klines for 20 symbols (≈3 GB)
.venv/bin/python -m tickstream.batch.backfill_klines --start 2021-01 --end 2026-10
.venv/bin/python -m tickstream.batch.backfill_klines --days 7      # latest days

# Live: start the broker, then the producer and the sink
docker compose up -d                          # console → http://localhost:8080
.venv/bin/python -m tickstream.stream.producer
.venv/bin/python -m tickstream.stream.consumer

.venv/bin/pytest
```

Set `STORAGE_ROOT=gs://<bucket>` in `.env` to write to Cloud Storage instead of `./data`.

## Roadmap

- [x] Kline backfill (monthly + daily archives), checksum-verified, idempotent
- [x] Live trade stream → Kafka → Parquet sink
- [x] Terraform: lake bucket, BigQuery layers, service accounts
- [ ] Load bronze into BigQuery; dbt staging → marts with tests
- [ ] Bank of Thailand FX ingestion (prices in THB)
- [ ] Airflow DAGs: daily batch, hourly trade compaction, dbt build
- [ ] Dashboard (public)
- [ ] CI: lint, tests, dbt parse, terraform validate

## Data

Market data from Binance's public [data archive](https://data.binance.vision) and public
WebSocket API. This project is for data engineering practice; nothing here is investment
advice.
