{{ config(materialized="table") }}

-- Does the live stream agree with the exchange? For the latest full UTC day the stream
-- covered, compare trades counted per minute from the WebSocket (fct_trades_minute)
-- with Binance's own one-minute candles from the archive (stg_klines.trade_count).
-- Both come from the same @trade feed, so a fully streamed minute should match exactly;
-- minutes the stream missed (host off, broker restart) show up as lower coverage.
with stream_day as (
    select max(cast(minute_start as date)) as day
    from {{ ref("fct_trades_minute") }}
    where cast(minute_start as date) < cast({{ dbt.current_timestamp() }} as date)
),

stream as (
    select symbol, minute_start, trades
    from {{ ref("fct_trades_minute") }}
    where cast(minute_start as date) = (select day from stream_day)
),

archive as (
    select symbol, open_time as minute_start, trade_count
    from {{ ref("stg_klines") }}
    -- prune to recent month shards first: on BigQuery stg_klines is a view over 60+ tables
    {% if target.type == "bigquery" -%}
    where shard >= format_date('%Y%m', date_sub(current_date(), interval 3 day))
    {%- else -%}
    where shard >= strftime(current_date - interval 3 day, '%Y%m')
    {%- endif %}
      and cast(open_time as date) = (select day from stream_day)
      and trade_count > 0
)

select
    (select day from stream_day)                                   as day,
    a.symbol,
    count(*)                                                       as archive_minutes,
    sum(case when s.trades is not null then 1 else 0 end)          as streamed_minutes,
    sum(case when s.trades = a.trade_count then 1 else 0 end)      as exact_minutes,
    sum(a.trade_count)                                             as archive_trades,
    sum(case when s.trades is not null then a.trade_count else 0 end) as archive_trades_in_streamed_minutes,
    coalesce(sum(s.trades), 0)                                     as stream_trades
from archive as a
left join stream as s
    on s.symbol = a.symbol and s.minute_start = a.minute_start
group by 1, 2
