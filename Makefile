# Common tasks. `make demo` needs nothing but Python 3.11+: no cloud account, no keys, no Docker.
PY      := .venv/bin/python
DBT     := ../.venv/bin/dbt
DEMO    ?= .demo
SYMBOLS ?= BTCUSDT ETHUSDT SOLUSDT
MONTH   ?= 2024-01

.PHONY: help venv demo demo-data demo-app lint test dbt-test docs media

help: ## List the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

venv: ## Create .venv with the pipeline, dbt (DuckDB) and the dashboard
	test -d .venv || python3 -m venv .venv
	.venv/bin/pip install -q -e ".[dev]" "dbt-core>=1.10" dbt-duckdb "streamlit>=1.68" plotly

demo: demo-data demo-app ## Land one month for 3 markets, build + test every model on DuckDB, open the dashboard

demo-data: venv ## The data half of the demo (lake → DuckDB → dbt build), in ./.demo
	STORAGE_ROOT=$(DEMO) $(PY) -m tickstream.batch.backfill_klines --symbols $(SYMBOLS) --start $(MONTH) --end $(MONTH)
	$(PY) scripts/ci_slice.py $(DEMO)
	cd dbt && export DBT_PROFILES_DIR=. DBT_TARGET=dev LAKE_ROOT=../$(DEMO) DUCKDB_PATH=../$(DEMO)/warehouse.duckdb \
	  && $(DBT) deps -q && $(DBT) build

demo-app: ## Serve the dashboard from the demo warehouse
	@# Point secrets at an empty file: a local secrets.toml (Cloud settings) would switch it to BigQuery.
	touch $(DEMO)/no-secrets.toml
	DBT_TARGET=dev DUCKDB_PATH=$(DEMO)/warehouse.duckdb .venv/bin/streamlit run dashboard/app.py \
	  --secrets.files $(DEMO)/no-secrets.toml

lint: ## ruff check + format check
	.venv/bin/ruff check src tests dashboard scripts
	.venv/bin/ruff format --check src tests dashboard scripts

test: ## Python unit tests with coverage
	.venv/bin/pytest -q --cov=tickstream --cov-report=term-missing:skip-covered

dbt-test: ## dbt unit tests only (fast, no data needed beyond the demo warehouse)
	cd dbt && DBT_PROFILES_DIR=. DBT_TARGET=dev LAKE_ROOT=../$(DEMO) DUCKDB_PATH=../$(DEMO)/warehouse.duckdb $(DBT) test --select "test_type:unit"

docs: ## Build the dbt docs site from the demo warehouse into dbt/target/static_index.html
	cd dbt && DBT_PROFILES_DIR=. DBT_TARGET=dev LAKE_ROOT=../$(DEMO) DUCKDB_PATH=../$(DEMO)/warehouse.duckdb $(DBT) docs generate --static

media: ## Re-record README/portfolio media from a dashboard on :8501 (pip install -e ".[media]")
	$(PY) scripts/capture_media.py http://localhost:8501 docs/media && scripts/make_media.sh docs/media
