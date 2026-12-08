"""Write a small public status file after each daily batch: did it pass, how many dbt
tests passed, how fresh the data is and how big the history is. The daily workflow
commits it as docs/status.json, so the portfolio can show live pipeline health and
the repository stays active (GitHub pauses schedules after 60 quiet days).

    python -m tickstream.batch.status --run-results dbt/target/build_results.json \
        --outcome success --run-url https://github.com/.../actions/runs/123 --out docs/status.json
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tickstream.common.config import settings


def summarise_run(run_results: dict[str, Any]) -> dict[str, Any]:
    """Count models and tests from a dbt run_results.json."""
    results = run_results.get("results", [])
    tests = [r for r in results if r["unique_id"].startswith("test.")]
    models = [r for r in results if r["unique_id"].startswith("model.")]
    return {
        "models": len(models),
        "models_ok": sum(r["status"] == "success" for r in models),
        "tests": len(tests),
        "tests_passed": sum(r["status"] == "pass" for r in tests),
        "build_seconds": round(float(run_results.get("elapsed_time", 0)), 1),
    }


def warehouse_facts(project: str) -> dict[str, Any]:
    """Total minute candles (table metadata, no scan) and the last complete day."""
    from google.cloud import bigquery

    client = bigquery.Client(project=project or None)
    raw = f"{client.project}.{settings.bq_dataset_raw}"
    rows = sum(client.get_table(t).num_rows or 0 for t in client.list_tables(raw) if t.table_id.startswith("klines_"))
    sql = f"select max(day) as d from `{client.project}.tickstream_marts.fct_candles_daily` where is_complete"
    day = next(iter(client.query(sql).result())).d
    return {"candle_rows": rows, "data_as_of": day.isoformat() if day else None}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--run-results", type=Path, required=True)
    ap.add_argument("--outcome", required=True, help="the job status: success | failure | cancelled")
    ap.add_argument("--run-url", default="")
    ap.add_argument("--out", type=Path, default=Path("docs/status.json"))
    ap.add_argument("--no-warehouse", action="store_true", help="skip the BigQuery lookups")
    args = ap.parse_args()

    status: dict[str, Any] = {
        "updated_at": datetime.now(UTC).replace(microsecond=0).isoformat(),
        "outcome": args.outcome,
        "run_url": args.run_url,
    }
    if args.run_results.exists():
        status |= summarise_run(json.loads(args.run_results.read_text()))
    if not args.no_warehouse:
        try:
            status |= warehouse_facts(settings.gcp_project)
        except Exception as exc:  # status must still be written when the warehouse is the problem
            status["warehouse_error"] = type(exc).__name__
    # Keep yesterday's facts when today's run could not produce them.
    if args.out.exists():
        previous = json.loads(args.out.read_text())
        for key in ("candle_rows", "data_as_of", "tests", "tests_passed", "models"):
            status.setdefault(key, previous.get(key))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(status, indent=2) + "\n")
    print(json.dumps(status))


if __name__ == "__main__":
    main()
