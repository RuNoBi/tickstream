{#- Use the layer name as-is (tickstream_staging, tickstream_marts) instead of
    dbt's default "<target schema>_<custom schema>". -#}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is none -%}{{ target.schema }}
  {%- else -%}tickstream_{{ custom_schema_name | trim }}{%- endif -%}
{%- endmacro %}
