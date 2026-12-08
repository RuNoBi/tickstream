{#- On BigQuery this is a view: the sandbox's 10 GB storage cap has room for the
    raw minute bars once, not twice. Downstream marts are small aggregates. -#}
{{ config(**({"materialized": "view"} if target.type == "bigquery"
             else ts_incremental("open_time", ["symbol", "open_time"]))) }}

-- One row per (symbol, minute). Monthly and daily archives can overlap for the
-- current month, so duplicates are dropped here; the monthly file wins.
-- `shard` is the month the row is stored under (klines_YYYYMM on BigQuery).
-- Keeping it in the dedupe window lets BigQuery push a filter on it down to
-- the wildcard tables, so a query over recent months reads only those tables.
with source as (
    select
        *,
        {% if target.type == "bigquery" -%}
        _TABLE_SUFFIX as shard
        {%- else -%}
        strftime(open_time, '%Y%m') as shard
        {%- endif %}
    from {{ source("bronze", "klines") }}
    {{ lookback_filter("open_time") }}
)

select
    symbol,
    open_time,
    open,
    high,
    low,
    close,
    volume                  as base_volume,
    quote_volume,
    trades                  as trade_count,
    taker_buy_base_volume,
    taker_buy_quote_volume,
    source_file,
    shard
from source
qualify row_number() over (
    partition by shard, symbol, open_time   -- a minute only ever lives in its own month's shard
    order by length(source_file) asc, source_file desc   -- monthly names are shorter
) = 1
