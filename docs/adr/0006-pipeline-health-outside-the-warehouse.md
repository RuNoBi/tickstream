# 0006 — Publish pipeline health outside the warehouse

**Status:** Accepted · Dec 2026

## Context

Reviewers should be able to see that the pipeline is running and passing, without a
login. The sandbox has no DML, so appending run records to a warehouse table each day
would mean a new table per run.

## Decision

- After every daily run — pass or fail — the workflow writes `docs/status.json` (outcome,
  dbt models and tests passed, build time, total minute candles from table metadata, last
  complete day) and commits it.
- The portfolio site reads that file (cached for an hour) and shows one line linking to
  the run.
- The dashboard's run history (last 30 days, pass rate, median duration, SLA of data ready
  by 09:00 Bangkok) comes from the public GitHub Actions API, also cached for an hour.

## Alternatives

- **Run results loaded into BigQuery:** possible with daily shards, but costs quota and
  adds tables for what Actions already records.
- **A status page service:** another account and integration.

## Consequences

- Health is visible with no warehouse cost, and the daily commit keeps scheduled
  workflows from being paused.
- The history only covers the batch on Actions; the hourly stream load runs in local
  Airflow and is reflected by the dashboard's "last loaded" chip instead.
