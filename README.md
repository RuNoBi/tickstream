# Tickstream

[![CI](https://github.com/RuNoBi/tickstream/actions/workflows/ci.yml/badge.svg)](https://github.com/RuNoBi/tickstream/actions/workflows/ci.yml)

**A batch + streaming data platform for crypto market data.** Six years of minute-level
prices and a live trade stream for 20 markets, landed in a data lake, modelled in a
warehouse and served to a dashboard.

> Status: **in active development** (Dec 2026). The whole pipeline runs locally end to
> end — ingestion, Kafka, dbt (29 tests), Airflow, dashboard. Moving the warehouse to
> BigQuery is next — see [Roadmap](#roadmap).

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
| Live stream | ~200 trades/s, **~50 ms** median exchange → lake-buffer latency |
| dbt | 8 models, **29 data tests**, full build on 62M rows in ~40 s (DuckDB) |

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
- **One set of SQL, two engines.** dbt runs on DuckDB over the local Parquet lake for
  development and CI, and on BigQuery in production. Engine differences (partitioning,
  merge strategy, medians) live in small macros, not in the models.
- **Tests that know the data.** A gap test compares each market with the best-covered
  market that day: exchange-wide maintenance passes, a hole in one symbol fails. It
  tolerates the one-minute holes that exist in Binance's own archive (e.g. SOLUSDT
  2023-02-14 has 1,439 rows) and was verified by injecting a 30-minute gap.
- **A timezone bug caught by a test.** The first build reported 2021-01-01 as 17 hours
  long: DuckDB was cutting days in the machine's zone (UTC+7). Day boundaries are now
  pinned to UTC.
- **Least privilege.** Terraform creates separate service accounts: the pipeline can write
  the lake and warehouse; the dashboard can only read the marts.

## Stack

Python 3.11+ (asyncio, httpx, Polars, PyArrow) · Redpanda (Kafka API) · DuckDB · Google
Cloud Storage · BigQuery · dbt · Apache Airflow 3 · Streamlit · Terraform · Docker ·
GitHub Actions

## Models

| Layer | Model | What it is |
|---|---|---|
| staging | `stg_klines` | 1-minute candles, deduplicated (monthly archive wins over daily) |
| staging | `stg_trades` | live trades, deduplicated on `(symbol, trade_id)` |
| marts | `fct_candles_hourly` / `fct_candles_daily` | OHLCV roll-ups with completeness flags |
| marts | `mart_daily_returns` | log returns, 30-day annualised volatility, drawdown |
| marts | `mart_btc_correlation` | 90/365-day correlation of each market with Bitcoin |
| marts | `mart_market_overview` | one row per market for the dashboard |
| marts | `fct_trades_minute` | per-minute VWAP, buy share and ingest latency from the stream |

## Run it locally

```bash
python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"
cp .env.example .env

# History: 1-minute klines for 20 symbols (≈3 GB)
.venv/bin/python -m tickstream.batch.backfill_klines --start 2021-01 --end 2026-10
.venv/bin/python -m tickstream.batch.backfill_klines --days 7      # latest days

# Live stream: broker + producer + sink, all in Docker
docker compose --profile stream up -d         # Redpanda console → http://localhost:8080

# Models and tests
cd dbt && DBT_PROFILES_DIR=. dbt deps && DBT_PROFILES_DIR=. dbt build && cd ..

# Orchestration
docker compose --profile airflow up -d        # Airflow → http://localhost:8081

# Dashboard
pip install streamlit plotly && streamlit run dashboard/app.py

.venv/bin/pytest
```

Set `STORAGE_ROOT=gs://<bucket>` in `.env` to write to Cloud Storage instead of `./data`.

## Roadmap

- [x] Kline backfill (monthly + daily archives), checksum-verified, idempotent
- [x] Live trade stream → Kafka → Parquet sink
- [x] Terraform: lake bucket, BigQuery layers, service accounts
- [x] dbt staging → marts with 29 tests (DuckDB locally)
- [x] Airflow 3 DAGs: daily batch (land → load → build → freshness), hourly stream models
- [x] Dashboard (Streamlit): overview, candles, drawdown, BTC correlation, stream health
- [x] CI: lint, unit tests, end-to-end dbt build on a data slice, terraform validate
- [ ] Provision GCP and run the same models on BigQuery
- [ ] Bank of Thailand FX ingestion (prices in THB)
- [ ] Public dashboard deployment

## Data

Market data from Binance's public [data archive](https://data.binance.vision) and public
WebSocket API. This project is for data engineering practice; nothing here is investment
advice.
