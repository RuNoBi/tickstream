{#- Median that works on both engines. -#}
{% macro approx_quantiles_p50(col) -%}
  {%- if target.type == "bigquery" -%}approx_quantiles({{ col }}, 2)[offset(1)]
  {%- else -%}approx_quantile({{ col }}, 0.5){%- endif -%}
{%- endmacro %}
