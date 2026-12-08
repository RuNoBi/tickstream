"""Read marts from DuckDB (dev) or BigQuery (prod) behind one function.

In the public deployment (Streamlit Community Cloud) the app runs as the
read-only `tickstream-dashboard` service account, whose key lives in the app's
secrets as [gcp_service_account]. It can read the marts dataset and nothing else.
"""

from __future__ import annotations

import os

import pandas as pd
import streamlit as st

TARGET = os.environ.get("DBT_TARGET", "dev")
DUCKDB_PATH = os.environ.get("DUCKDB_PATH", os.path.join(os.path.dirname(__file__), "..", "data", "warehouse.duckdb"))
PROJECT = os.environ.get("GCP_PROJECT", "")
MAX_BYTES = 2 * 1024**3  # hard cap per dashboard query: protects the free monthly quota

TABLES = [
    "mart_market_overview",
    "mart_daily_returns",
    "fct_candles_daily",
    "mart_btc_correlation",
    "fct_trades_minute",
    "fct_usd_thb_daily",
    "mart_stream_reconciliation",
]


def _table(name: str) -> str:
    return f"`{PROJECT}.tickstream_marts.{name}`" if TARGET == "prod" else f"tickstream_marts.{name}"


@st.cache_resource(show_spinner=False)
def _bigquery():
    from google.cloud import bigquery

    try:
        info = dict(st.secrets["gcp_service_account"])
    except (KeyError, FileNotFoundError, st.errors.StreamlitSecretNotFoundError):
        return bigquery.Client(project=PROJECT)  # local: application-default credentials
    from google.oauth2 import service_account

    creds = service_account.Credentials.from_service_account_info(info)
    return bigquery.Client(project=PROJECT or info["project_id"], credentials=creds)


# Ten-minute cache: visitors share results, so traffic barely touches BigQuery.
@st.cache_data(ttl=600, show_spinner=False)
def query(sql: str) -> pd.DataFrame:
    sql = sql.format(**{n: _table(n) for n in TABLES})
    if TARGET == "prod":
        from google.cloud import bigquery

        job = _bigquery().query(sql, job_config=bigquery.QueryJobConfig(maximum_bytes_billed=MAX_BYTES))
        return job.to_dataframe()
    import duckdb

    with duckdb.connect(DUCKDB_PATH, read_only=True) as con:
        con.execute("set TimeZone = 'UTC'")
        return con.execute(sql).df()


@st.cache_data(ttl=600, show_spinner=False)
def table_info() -> pd.DataFrame:
    """Rows, size and last build time of each mart, from warehouse metadata (no table scan)."""
    rows = []
    if TARGET == "prod":
        client = _bigquery()
        for n in TABLES:
            t = client.get_table(f"{PROJECT or client.project}.tickstream_marts.{n}")
            rows.append({"table": n, "rows": t.num_rows, "mb": (t.num_bytes or 0) / 1e6, "built": t.modified})
    else:
        import duckdb

        with duckdb.connect(DUCKDB_PATH, read_only=True) as con:
            for n in TABLES:
                cnt = con.execute(f"select count(*) from tickstream_marts.{n}").fetchone()[0]
                rows.append({"table": n, "rows": cnt, "mb": None, "built": None})
    return pd.DataFrame(rows)
