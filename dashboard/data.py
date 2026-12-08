"""Read marts from DuckDB (dev) or BigQuery (prod) behind one function."""

from __future__ import annotations

import os

import pandas as pd
import streamlit as st

TARGET = os.environ.get("DBT_TARGET", "dev")
DUCKDB_PATH = os.environ.get("DUCKDB_PATH", os.path.join(os.path.dirname(__file__), "..", "data", "warehouse.duckdb"))
PROJECT = os.environ.get("GCP_PROJECT", "")


def _table(name: str) -> str:
    return f"`{PROJECT}.tickstream_marts.{name}`" if TARGET == "prod" else f"tickstream_marts.{name}"


@st.cache_data(ttl=600, show_spinner=False)
def query(sql: str) -> pd.DataFrame:
    sql = sql.format(**{n: _table(n) for n in TABLES})
    if TARGET == "prod":
        from google.cloud import bigquery

        return bigquery.Client(project=PROJECT).query(sql).to_dataframe()
    import duckdb

    with duckdb.connect(DUCKDB_PATH, read_only=True) as con:
        con.execute("set TimeZone = 'UTC'")
        return con.execute(sql).df()


TABLES = [
    "mart_market_overview",
    "mart_daily_returns",
    "fct_candles_daily",
    "mart_btc_correlation",
    "fct_trades_minute",
]
