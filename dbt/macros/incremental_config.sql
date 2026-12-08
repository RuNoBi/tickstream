{#- Settings for large time-series models.
    DuckDB (dev/CI) → incremental, delete+insert on the key, trailing lookback.
    BigQuery        → rebuilt as a table clustered by symbol + time. The project
                      runs on the BigQuery sandbox, which has no DML (so no MERGE)
                      and drops partitions older than 60 days (so no date
                      partitioning). A full rebuild reads ~5 GB per model —
                      well inside the free 1 TB/month of queries. -#}
{% macro ts_incremental(time_column, unique_key) -%}
  {%- if target.type == "bigquery" -%}
    {{ return({"materialized": "table", "cluster_by": ["symbol", time_column]}) }}
  {%- else -%}
    {{ return({
        "materialized": "incremental",
        "unique_key": unique_key,
        "incremental_strategy": "delete+insert",
        "on_schema_change": "append_new_columns",
    }) }}
  {%- endif -%}
{%- endmacro %}

{#- Plain tables: clustered on BigQuery, nothing special on DuckDB. -#}
{% macro ts_table(time_column) -%}
  {{ return({"materialized": "table", "cluster_by": (["symbol", time_column] if target.type == "bigquery" else none)}) }}
{%- endmacro %}

{#- Reprocess a trailing window so late or corrected data is picked up. -#}
{% macro lookback_filter(time_column, days=3) -%}
  {% if is_incremental() -%}
  where {{ time_column }} >= (select {{ dbt.dateadd("day", -days, "max(" ~ time_column ~ ")") }} from {{ this }})
  {%- endif %}
{%- endmacro %}
