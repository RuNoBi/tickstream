{{ config(**ts_incremental("open_time", ["symbol", "open_time"])) }}

-- One row per (symbol, minute). Monthly and daily archives can overlap for the
-- current month, so duplicates are dropped here; the monthly file wins.
with source as (
    select * from {{ source("bronze", "klines") }}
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
    source_file
from source
qualify row_number() over (
    partition by symbol, open_time
    order by length(source_file) asc, source_file desc   -- monthly names are shorter
) = 1
