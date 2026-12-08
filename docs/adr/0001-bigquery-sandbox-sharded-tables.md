# 0001 — Run production on the BigQuery sandbox with sharded raw tables

**Status:** Accepted · Dec 2026

## Context

The project must cost nothing and need no credit card. BigQuery's sandbox gives 10 GB of
storage and 1 TB of queries a month, but has no DML (`MERGE`, `UPDATE`, `DELETE`), no
Cloud Storage, and expires tables and partitions 60 days after they are written. The
history is 62M one-minute candles (~6.6 GB) and grows every day.

## Decision

- Raw data is sharded into one table per month (`klines_YYYYMM`) and per day
  (`trades_YYYYMMDD`). Each shard is reloaded whole with `WRITE_TRUNCATE`, which is
  idempotent without `MERGE`. Models read them through wildcard tables.
- `stg_klines` is a view, so the minute bars are stored once.
- The shard suffix is exposed as a `shard` column and included in the dedupe window, so
  BigQuery can prune shards through the view.
- On BigQuery, minute-bar tests check only the shards touching the last 7 days (history
  is immutable once loaded); DuckDB and CI still test everything.
- The daily job pushes back each table's expiry (`--keep-alive`).

## Alternatives

- **Partitioned tables + `MERGE`:** the normal design, but needs billing.
- **Postgres on a free VM:** no columnar engine, and a server to babysit.
- **DuckDB only:** fine locally, but no shared warehouse for a public dashboard.

## Consequences

- Query cost per build fell from 22 GB to 6 GB (~18% of the monthly quota at one build a
  day); tests went from 2.1 GB to 0.007 GB each once shards were prunable.
- More tables to manage, and a forgotten keep-alive would let history expire — so the
  history load is rerunnable at any time.
- Moving to a billed project is a config change (`terraform apply -var
  enable_lake_bucket=true`), not a rewrite.
