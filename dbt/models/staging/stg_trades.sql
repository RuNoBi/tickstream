{#- A view on BigQuery: raw trades are kept for two days only (storage cap), and a
    table copy would double them. fct_trades_minute keeps the per-minute summary. -#}
{{ config(**({"materialized": "view"} if target.type == "bigquery"
             else ts_incremental("trade_time", ["symbol", "trade_id"]))) }}

-- The Kafka sink is at-least-once; a replay can land a trade twice.
-- `shard` is the day the row is stored under (trades_YYYYMMDD on BigQuery); keeping
-- it in the dedupe window lets a filter on it skip older day tables.
with source as (
    select
        *,
        {% if target.type == "bigquery" -%}
        _TABLE_SUFFIX as shard
        {%- else -%}
        strftime(trade_time, '%Y%m%d') as shard
        {%- endif %}
    from {{ source("bronze", "trades") }}
    {{ lookback_filter("trade_time", 1) }}
)

select
    symbol,
    trade_id,
    price,
    qty                                   as base_qty,
    price * qty                           as quote_qty,
    case when is_buyer_maker then 'sell' else 'buy' end as aggressor_side,
    trade_time,
    ingest_time,
    {{ dbt.datediff("trade_time", "ingest_time", "millisecond") }} as ingest_lag_ms,
    shard
from source
-- a trade has one trade_time, so it only ever lives in its own day's shard
qualify row_number() over (partition by shard, symbol, trade_id order by ingest_time) = 1
