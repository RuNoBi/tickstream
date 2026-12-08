# 0004 — Run the daily batch on GitHub Actions; keep Airflow for the stream

**Status:** Accepted · Dec 2026

## Context

The daily batch (land archives → load → dbt build → freshness) must run even when the
laptop is off. An always-on scheduler host costs money; the project budget is zero.

## Decision

The daily batch runs on GitHub Actions at 01:15 UTC (08:15 Bangkok) as the least-privilege
pipeline service account. Its runner starts with an empty lake, so it lands whole months
(`--whole-months`) before reloading month shards. Airflow 3 (Docker) runs the same steps as
a DAG for local work and runs the hourly stream load, which needs the local Kafka sink.

## Alternatives

- **Airflow on a free VM:** free tiers are too small for Airflow and Redpanda together.
- **Cloud Scheduler + Cloud Run:** needs billing.

## Consequences

- The batch is independent of any machine; each run is logged and linkable.
- Two definitions of the batch (workflow and DAG) must be kept in step.
- GitHub pauses scheduled workflows after 60 days without repository activity; the daily
  status commit (see 0006) keeps the repository active.
- The live stream still depends on the local host (see the runbook).
