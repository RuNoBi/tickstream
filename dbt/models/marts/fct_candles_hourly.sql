{{ config(**ts_incremental("hour_start", ["symbol", "hour_start"])) }}

-- Hourly OHLCV rolled up from one-minute candles.
with minutes as (
    select * from {{ ref("stg_klines") }}
    {% if is_incremental() -%}
    where open_time >= (select {{ dbt.dateadd("day", -3, "max(hour_start)") }} from {{ this }})
    {%- endif %}
)

select
    symbol,
    {{ dbt.date_trunc("hour", "open_time") }}      as hour_start,
    min_by(open, open_time)                        as open,
    max(high)                                      as high,
    min(low)                                       as low,
    max_by(close, open_time)                       as close,
    sum(base_volume)                               as base_volume,
    sum(quote_volume)                              as quote_volume,
    sum(trade_count)                               as trade_count,
    sum(taker_buy_quote_volume) / nullif(sum(quote_volume), 0) as taker_buy_ratio,
    count(*)                                       as minutes_present
from minutes
group by 1, 2
