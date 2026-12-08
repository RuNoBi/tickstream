{#- Shared settings for large time-series tables:
    BigQuery → partitioned by day, clustered by symbol, MERGE on the key.
    DuckDB   → delete+insert on the key. -#}
{% macro ts_incremental(time_column, unique_key) -%}
  {{ return({
      "materialized": "incremental",
      "unique_key": unique_key,
      "incremental_strategy": "merge" if target.type == "bigquery" else "delete+insert",
      "partition_by": ({"field": time_column, "data_type": "timestamp", "granularity": "day"}
                       if target.type == "bigquery" else none),
      "cluster_by": (["symbol"] if target.type == "bigquery" else none),
      "on_schema_change": "append_new_columns",
  }) }}
{%- endmacro %}

{#- Reprocess a trailing window so late or corrected data is picked up. -#}
{% macro lookback_filter(time_column, days=3) -%}
  {% if is_incremental() -%}
  where {{ time_column }} >= (select {{ dbt.dateadd("day", -days, "max(" ~ time_column ~ ")") }} from {{ this }})
  {%- endif %}
{%- endmacro %}
