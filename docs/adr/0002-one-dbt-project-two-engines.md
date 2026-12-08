# 0002 — One dbt project on two engines

**Status:** Accepted · Dec 2026

## Context

Development and CI should be fast, free and offline; production lives in BigQuery. Two
copies of the SQL would drift.

## Decision

One dbt project with two targets: `dev` is DuckDB reading the local Parquet lake directly
(`read_parquet` sources), `prod` is BigQuery. Engine differences — partitioning and
clustering, merge strategy, medians, `_TABLE_SUFFIX` — live in a few small macros, never in
the models. CI builds and tests every model on a one-month slice with DuckDB, then
compiles the BigQuery target (`dbt parse --target prod`).

## Alternatives

- **BigQuery for everything:** slow feedback, uses quota, needs credentials in CI.
- **Separate SQL per engine:** guaranteed drift.

## Consequences

- A full build on 62M rows takes ~40 s on DuckDB and ~36 s on BigQuery; CI needs no cloud
  credentials, and the dbt docs site is built the same way.
- Every macro is a place where engines can disagree, so the unit tests and data tests run
  on both.
- A timezone bug showed the risk: DuckDB cut days in the machine's zone (UTC+7) until the
  profile pinned `TimeZone: UTC`.
