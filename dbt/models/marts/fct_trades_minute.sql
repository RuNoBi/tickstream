{{ config(**ts_incremental("minute_start", ["symbol", "minute_start"])) }}

-- Live market microstructure per minute from the trade stream:
-- VWAP, buy/sell pressure and ingest latency
-- (trade time to receipt by the producer, before Kafka and the lake).
with t as (
    select * from {{ ref("stg_trades") }}
    {% if is_incremental() -%}
    where trade_time >= (select {{ dbt.dateadd("hour", -2, "max(minute_start)") }} from {{ this }})
    {%- endif %}
)

select
    symbol,
    {{ dbt.date_trunc("minute", "trade_time") }}                         as minute_start,
    count(*)                                                             as trades,
    sum(quote_qty) / nullif(sum(base_qty), 0)                            as vwap,
    sum(quote_qty)                                                       as quote_volume,
    sum(case when aggressor_side = 'buy' then quote_qty else 0 end)
        / nullif(sum(quote_qty), 0)                                      as buy_share,
    {{ approx_quantiles_p50("ingest_lag_ms") }}                                  as median_ingest_lag_ms
from t
group by 1, 2
