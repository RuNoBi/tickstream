# Airflow + the tickstream package + dbt, in one image.
FROM apache/airflow:slim-3.4.0-python3.12

USER airflow
COPY --chown=airflow pyproject.toml /opt/tickstream/pyproject.toml
COPY --chown=airflow src /opt/tickstream/src
RUN pip install --no-cache-dir /opt/tickstream "dbt-core>=1.10" dbt-duckdb dbt-bigquery
