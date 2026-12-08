{#- A view on BigQuery: raw trades are kept for two days only (storage cap), and a
    table copy would double them. fct_trades_minute keeps the per-minute summary. -#}
{{ config(**({"materialized": "view"} if target.type == "bigquery"
             else ts_incremental("trade_time", ["symbol", "trade_id"]))) }}

-- The Kafka sink is at-least-once; a replay can land a trade twice.
with source as (
    select * from {{ source("bronze", "trades") }}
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
    {{ dbt.datediff("trade_time", "ingest_time", "millisecond") }} as ingest_lag_ms
from source
qualify row_number() over (partition by symbol, trade_id order by ingest_time) = 1
