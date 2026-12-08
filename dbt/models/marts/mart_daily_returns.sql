{{ config(materialized="table",
          partition_by=({"field": "day", "data_type": "date"} if target.type == "bigquery" else none),
          cluster_by=(["symbol"] if target.type == "bigquery" else none)) }}

-- Daily returns and risk metrics per symbol.
--   log_return       ln(close_t / close_t-1)
--   volatility_30d   annualised (√365) stdev of 30 daily log returns — crypto trades every day
--   drawdown         % below the running all-time high close
with daily as (
    select symbol, day, close, quote_volume
    from {{ ref("fct_candles_daily") }}
    where is_complete or day = (select max(day) from {{ ref("fct_candles_daily") }})
),

returns as (
    select
        *,
        ln(close / lag(close) over (partition by symbol order by day)) as log_return,
        max(close) over (partition by symbol order by day rows between unbounded preceding and current row)
            as running_high
    from daily
)

select
    symbol,
    day,
    close,
    quote_volume,
    log_return,
    exp(log_return) - 1                                           as simple_return,
    stddev_samp(log_return) over (
        partition by symbol order by day rows between 29 preceding and current row
    ) * sqrt(365)                                                 as volatility_30d,
    avg(quote_volume) over (
        partition by symbol order by day rows between 29 preceding and current row
    )                                                             as avg_quote_volume_30d,
    running_high,
    close / running_high - 1                                      as drawdown
from returns
