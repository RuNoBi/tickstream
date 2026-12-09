# Runbook

What to check when something looks wrong, fastest check first. Times are Bangkok (UTC+7).

| Component | Where it runs | Schedule | Health signal |
|---|---|---|---|
| Daily batch | GitHub Actions (`daily-batch.yml`) | 08:15 daily, fallback 11:15 | badge in README, `docs/status.json`, dashboard → Pipeline |
| Hourly stream load | Airflow in Docker on the local host (`tickstream_stream_hourly`) | every hour | dashboard header chip "Stream live / last loaded …" |
| Dashboard | Streamlit Community Cloud | always on | `keep-awake.yml` every 6 h |
| dbt docs | GitHub Pages (`docs.yml`) | on dbt changes | https://runobi.github.io/tickstream/ |

## Daily batch failed

1. Open the failed run (README badge or `docs/status.json` → `run_url`) and find the
   first red step.
2. **Land klines** failed, or `data_as_of` in `docs/status.json` is two days old: Binance
   publishes the previous day's archive shortly after midnight UTC and is sometimes late.
   The 11:15 fallback run picks it up; to do it sooner: *Actions → Daily batch → Run workflow*.
   GitHub can also delay or skip scheduled runs, which the fallback covers too.
3. **Land USD/THB** failed with 401/403: the Bank of Thailand key has expired or been
   revoked. Issue a new one on the BOT API portal and update the `BOT_API_KEY` repository
   secret.
4. **Load warehouse** or **dbt build** failed with a permission error: the pipeline
   service-account key (`GCP_PIPELINE_KEY` secret) was rotated or deleted. Create a new
   key for `tickstream-pipeline` and update the secret.
5. **dbt build** failed on a test: read the failing test's SQL in the log
   (`dbt build` prints the compiled path). A gap test failing for one symbol on one day is
   usually a hole in Binance's own archive — check the day's row count before changing
   the test.
6. After a fix, rerun the workflow; the status file and the portfolio line update on the
   next run.

Scheduled workflows stop after 60 days without repository activity; the daily status
commit prevents that. If they were paused anyway, re-enable them under *Actions*.

## Dashboard shows an error or "Stream offline"

- **App asleep / not loading:** open https://tickstream.streamlit.app and click *Yes, get
  this app back up*. Check the last `keep-awake.yml` run.
- **`KeyError` or `ImportError` right after a deploy:** Streamlit Cloud kept an old
  module in memory. *Manage app → ⋮ → Reboot app.*
- **"last loaded" is hours old:** the stream host is off. On the local machine, open
  Docker Desktop — containers restart on their own (`restart: unless-stopped`). If not:
  `docker compose up -d` (profiles come from `COMPOSE_PROFILES` in `.env`). Check the DAG
  is unpaused: `docker compose exec airflow airflow dags unpause tickstream_stream_hourly`.
  Recreating the Airflow container resets its metadata DB; the DAG is created unpaused.

## Query quota

The sandbox allows 1 TB of queries a month. Expected use: ~6 GB per daily build, ~0.6 GB
per hourly stream load, dashboard queries capped at 2 GB each and cached for 10 minutes.
If a build suddenly bills far more, a test or model has stopped pruning shards — compare
bytes billed per node in the BigQuery job history.

## History expiring

Sandbox tables expire 60 days after they are written; the daily batch pushes expiry back
(`--keep-alive`). If history is missing, reload it — it is idempotent:

```bash
.venv/bin/python -m tickstream.batch.load_bigquery --months 2021-01:2026-11 --days 7
cd dbt && DBT_PROFILES_DIR=. dbt build --target prod
```

## Shutting the local host down

Nothing needs stopping first: containers come back when Docker Desktop starts. While the
host is off, the stream has a gap for that time; the daily batch is unaffected.
