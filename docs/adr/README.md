# Architecture decision records

Short records of the decisions that shape Tickstream: the context, what was chosen, what
was rejected and what it costs. Newest last.

| # | Decision | Status |
|---|---|---|
| [0001](0001-bigquery-sandbox-sharded-tables.md) | Run production on the BigQuery sandbox with sharded raw tables | Accepted |
| [0002](0002-one-dbt-project-two-engines.md) | One dbt project on two engines: DuckDB for dev/CI, BigQuery for prod | Accepted |
| [0003](0003-at-least-once-stream-idempotent-files.md) | At-least-once streaming into idempotent Parquet files | Accepted |
| [0004](0004-daily-batch-on-github-actions.md) | Run the daily batch on GitHub Actions; keep Airflow for the stream | Accepted |
| [0005](0005-public-dashboard-read-only-identity.md) | Public dashboard on Streamlit Community Cloud with a read-only identity | Accepted |
| [0006](0006-pipeline-health-outside-the-warehouse.md) | Publish pipeline health outside the warehouse | Accepted |
