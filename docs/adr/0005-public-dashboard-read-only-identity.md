# 0005 — Public dashboard with a read-only identity and a query cap

**Status:** Accepted · Dec 2026

## Context

Anyone on the internet can open the dashboard. Every chart is a BigQuery query against a
1 TB/month free quota shared with the pipeline.

## Decision

- Hosted on Streamlit Community Cloud (free).
- Runs as its own service account (Terraform) that can only read the marts dataset.
- Every query has `maximum_bytes_billed` of 2 GB, and results are cached for 10 minutes,
  so visitors share them.
- Tabs render lazily: only the open tab queries.
- Metadata (row counts, last build) comes from table metadata, not scans.
- A GitHub Actions job opens the app every 6 hours so it is awake when someone visits.

## Alternatives

- **Static export of charts:** cheap but not live.
- **The pipeline identity:** would give a public app write access.

## Consequences

- A leaked dashboard key can only read published marts.
- Heavy traffic can't exhaust the quota faster than 2 GB per uncached query.
- Streamlit Cloud keeps imported modules across deploys, so changes to an existing
  module can need an app reboot (new modules don't).
