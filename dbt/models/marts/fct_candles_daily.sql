{{ config(materialized="table",
          partition_by=({"field": "day", "data_type": "date"} if target.type == "bigquery" else none),
          cluster_by=(["symbol"] if target.type == "bigquery" else none)) }}

-- Daily OHLCV (UTC days) from hourly candles; a day is complete when all
-- 1,440 minutes are present.
select
    symbol,
    cast(hour_start as date)                 as day,
    min_by(open, hour_start)                 as open,
    max(high)                                as high,
    min(low)                                 as low,
    max_by(close, hour_start)                as close,
    sum(base_volume)                         as base_volume,
    sum(quote_volume)                        as quote_volume,
    sum(trade_count)                         as trade_count,
    sum(minutes_present)                     as minutes_present,
    sum(minutes_present) = 1440              as is_complete
from {{ ref("fct_candles_hourly") }}
group by 1, 2
