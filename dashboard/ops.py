"""Operational data for the Pipeline tab that lives outside the warehouse.

Kept in its own module (not data.py) so a redeploy picks it up without an app reboot:
Streamlit Cloud keeps already-imported modules in memory across git pulls.
"""

from __future__ import annotations

import pandas as pd
import streamlit as st

DAILY_RUNS_API = "https://api.github.com/repos/RuNoBi/tickstream/actions/workflows/daily-batch.yml/runs?per_page=60"


@st.cache_data(ttl=3600, show_spinner=False)
def run_history() -> pd.DataFrame:
    """Recent daily-batch runs from the public GitHub Actions API (no warehouse cost).

    One request an hour per app instance stays far inside the unauthenticated limit.
    Returns an empty frame if GitHub can't be reached, so the dashboard still renders.
    """
    import json
    import urllib.request

    req = urllib.request.Request(DAILY_RUNS_API, headers={"Accept": "application/vnd.github+json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            runs = json.load(resp)["workflow_runs"]
    except Exception:
        return pd.DataFrame()
    rows = [
        {
            "started": pd.Timestamp(r["run_started_at"]),
            "minutes": (pd.Timestamp(r["updated_at"]) - pd.Timestamp(r["run_started_at"])).total_seconds() / 60,
            "outcome": r["conclusion"] or r["status"],
            "trigger": "schedule" if r["event"] == "schedule" else "manual",
            "url": r["html_url"],
        }
        for r in runs
        if r["status"] == "completed"
    ]
    return pd.DataFrame(rows)
