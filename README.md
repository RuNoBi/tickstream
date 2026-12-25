# Tickstream

[![CI](https://github.com/RuNoBi/tickstream/actions/workflows/ci.yml/badge.svg)](https://github.com/RuNoBi/tickstream/actions/workflows/ci.yml)
[![Daily batch](https://github.com/RuNoBi/tickstream/actions/workflows/daily-batch.yml/badge.svg)](https://github.com/RuNoBi/tickstream/actions/workflows/daily-batch.yml)
[![Dashboard up](https://github.com/RuNoBi/tickstream/actions/workflows/keep-awake.yml/badge.svg)](https://github.com/RuNoBi/tickstream/actions/workflows/keep-awake.yml)

**A batch + streaming data pipeline for crypto market data.** Six years of minute-level
prices and a live trade stream for 20 markets, landed in a data lake, modelled in a
warehouse with dbt and served to a public dashboard.

**[Live dashboard](https://tickstream.streamlit.app)** ·
**[Case study](https://puttaradol.com/work/tickstream)** ·
[Write-up: 62M rows on BigQuery's free tier](https://puttaradol.com/writing/62m-rows-on-bigquery-free-tier) ·
[dbt docs & lineage](https://runobi.github.io/tickstream/) ·
[Walkthrough video (mp4)](docs/media/walkthrough.mp4) ·
[Architecture](#architecture) · [Design decisions](#design-decisions) ·
[ADRs](docs/adr/) · [Runbook](docs/runbook.md)

<a href="https://tickstream.streamlit.app"><img src="docs/media/walkthrough.gif" alt="Walkthrough of the Tickstream dashboard: market overview, prices in baht, candles with moving averages, comparison, live stream and pipeline tabs" width="100%"></a>

## What this project demonstrates

- **Batch and streaming in one pipeline** — async backfill of 1,398 monthly archives
  (62.2M rows) and a live Binance trade stream through Kafka (Redpanda), both landing in
  one Parquet lake.
- **One set of dbt models on two engines** — DuckDB for development and CI, BigQuery in
  production; 11 models and 29 data tests, including a cross-market gap test.
- **Production on a zero-cost budget** — the BigQuery sandbox has no DML and a 60-day
  expiry, so raw data is sharded and reloaded idempotently; query cost per build was cut
  from 22 GB to 6 GB by making shards prunable through a view.
- **Runs without a laptop** — the daily batch runs on GitHub Actions as a least-privilege
  service account; the dashboard runs read-only with a 2 GB cap per query.
- **Debugging by measurement** — a stream that drifted 8 s behind the exchange, and a
  timezone bug that made a day 17 hours long, both found and fixed with numbers.
- **Infrastructure as code** — Terraform for datasets and service accounts; Airflow 3 for
  hourly stream loads; CI for lint, unit tests, an end-to-end dbt build and terraform validate.

> Status: **in active development** (Dec 2026). The daily batch runs in the cloud on
> GitHub Actions; the live stream runs on a local Docker host and loads into BigQuery
> hourly — see [Roadmap](#roadmap).

<table>
<tr>
<td><img src="docs/media/tab-markets.png" alt="Markets tab: KPI cards, top movers, market table with sparklines"></td>
<td><img src="docs/media/tab-price.png" alt="Price and risk tab: candles with moving averages, volume and drawdown"></td>
</tr>
<tr>
<td><img src="docs/media/tab-live.png" alt="Live stream tab: trades per minute, share by market, buy pressure"></td>
<td><img src="docs/media/tab-pipeline.png" alt="Pipeline tab: lineage graph, mart metadata, run book"></td>
</tr>
</table>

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

  L & L2 & L3 -->|load jobs<br/>sharded, WRITE_TRUNCATE| BQ[(BigQuery<br/>raw → staging → marts)]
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
| Live stream | ~200 trades/s, received **~50 ms** (median) after each trade; written to Parquet every 60 s |
| dbt | 11 models, **29 data tests** + 2 unit tests; full build on 62M rows in ~40 s (DuckDB) / **36 s (BigQuery)** |
| Daily DAG on BigQuery | **48 s** end to end (land → load → build → freshness) |
| Query cost per build | **6 GB** (down from 22 GB) — ~18% of the free monthly quota at one run a day |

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
- **Production on a zero-cost budget.** The warehouse runs on the BigQuery sandbox (no
  billing account), which has no DML, no Cloud Storage, a 10 GB storage cap and drops
  partitions older than 60 days. So raw data is sharded into one table per month
  (`klines_YYYYMM`) and per day (`trades_YYYYMMDD`), each reloaded with
  `WRITE_TRUNCATE` (idempotent without `MERGE`), and read through wildcard tables.
  `stg_klines` is a view so the 62M minute bars are stored once (~6.6 GB).
- **Measuring query cost, then cutting it by 73%.** The first BigQuery build billed 22 GB,
  mostly tests re-reading the full history through the view. Exposing `_TABLE_SUFFIX`
  as a `shard` column and adding it to the dedupe window lets BigQuery prune tables
  through the view (2.1 GB → 0.007 GB per test). History is immutable once loaded, so
  on BigQuery the minute-bar tests check the shards touching the last 7 days; DuckDB and
  CI still test everything.
- **Runs without a laptop.** The daily batch (land → load → dbt build → freshness) runs on
  GitHub Actions at 01:15 UTC as the pipeline service account. Its runner starts with an
  empty lake, so it lands whole months (`--whole-months`) before reloading month shards,
  and it pushes back the sandbox's 60-day table expiry so history never ages out.
- **A third source with its own rules: Bank of Thailand USD/THB.** The BOT API serves at
  most 31 days per request and publishes on Thai business days only. History is landed
  month by month once; the daily job refetches the last 45 days (2 requests) and the
  loader merges them into the warehouse table. Crypto trades every day, so weekends and
  holidays carry the last published rate forward — the spine includes BOT's own dates, so
  1 Jan 2021 (a holiday) still gets 30 Dec 2020's rate. Assumes 1 USDT = 1 USD.
- **Least privilege.** Terraform creates separate service accounts: the pipeline can only
  read and write tables in the tickstream datasets; the public dashboard can only read the
  marts, and each of its queries is capped at 2 GB billed.

## Stack

Python 3.11+ (asyncio, httpx, Polars, PyArrow) · Bank of Thailand API · Redpanda (Kafka API) · DuckDB ·
BigQuery · dbt · Apache Airflow 3 · Streamlit · Terraform · Docker ·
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
| staging | `stg_fx_usd_thb` | Bank of Thailand daily USD/THB (business days) |
| marts | `fct_usd_thb_daily` | a USD/THB rate for every crypto day; holidays carry the last rate forward |
| marts | `mart_stream_reconciliation` | the live stream checked minute by minute against the exchange's own candles |

## Run it locally

**Two-minute demo, no cloud account or keys:** `make demo` lands one month of minute data
for 3 markets, builds and tests every dbt model on DuckDB (11 models, 29 data tests,
2 unit tests) and opens the dashboard on it. `make help` lists the other tasks.

The full setup:

```bash
python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"
cp .env.example .env

# History: 1-minute klines for 20 symbols (≈3 GB)
.venv/bin/python -m tickstream.batch.backfill_klines --start 2021-01 --end 2026-10
.venv/bin/python -m tickstream.batch.backfill_klines --days 7      # latest days

# Live stream: broker + producer + sink, all in Docker
docker compose --profile stream up -d         # Redpanda console → http://localhost:8080
# (COMPOSE_PROFILES in .env starts stream + Airflow with a plain `docker compose up -d`)

# Models and tests
cd dbt && DBT_PROFILES_DIR=. dbt deps && DBT_PROFILES_DIR=. dbt build && cd ..

# Orchestration
docker compose --profile airflow up -d        # Airflow → http://localhost:8081

# Dashboard
pip install streamlit plotly && streamlit run dashboard/app.py

.venv/bin/pytest

# Re-record the README / portfolio media from a running dashboard
.venv/bin/pip install -e ".[media]" && .venv/bin/playwright install chromium
.venv/bin/python scripts/capture_media.py http://localhost:8501 docs/media && scripts/make_media.sh docs/media
```

### Production (BigQuery)

Works on the free BigQuery sandbox — no billing account needed.

```bash
gcloud auth application-default login          # set GCP_PROJECT in .env
.venv/bin/python -m tickstream.batch.load_bigquery --months 2021-01:2026-11 --days 7
cd dbt && DBT_PROFILES_DIR=. dbt build --target prod && cd ..
DBT_TARGET=prod docker compose --profile airflow up -d   # DAGs load and build in BigQuery
DBT_TARGET=prod streamlit run dashboard/app.py
```

Sandbox tables expire 60 days after they are written; the daily DAG keeps recent shards
fresh, and the history load above can be rerun at any time (it is idempotent). On a billed
project, `terraform apply -var enable_lake_bucket=true` adds a Cloud Storage lake and
`STORAGE_ROOT=gs://<bucket>` writes the lake there.

## Roadmap

- [x] Kline backfill (monthly + daily archives), checksum-verified, idempotent
- [x] Live trade stream → Kafka → Parquet sink
- [x] Terraform: BigQuery layers, service accounts (lake bucket optional)
- [x] dbt staging → marts with 29 tests (DuckDB locally)
- [x] Airflow 3 DAGs: daily batch (land → load → build → freshness), hourly stream load + models (~0.6 GB a run on BigQuery)
- [x] Dashboard (Streamlit): overview, candles, drawdown, BTC correlation, stream health
- [x] CI: lint, unit tests, end-to-end dbt build on a data slice, terraform validate
- [x] Same models and tests on BigQuery (sandbox), loaded and scheduled by Airflow
- [x] Bank of Thailand USD/THB ingestion — prices in baht on the dashboard
- [x] Daily batch in the cloud (GitHub Actions, least-privilege service account)
- [x] Public dashboard (Streamlit Community Cloud, read-only identity)
- [x] dbt docs site, unit tests for the FX carry-forward and drawdown logic, run history and SLA in the dashboard
- [ ] Always-on stream host

## Data

Market data from Binance's public [data archive](https://data.binance.vision) and public
WebSocket API. This project is for data engineering practice; nothing here is investment
advice.
