-- Every market should have as many minutes in a day as the best-covered market
-- that day. Exchange-wide pauses (Binance maintenance, e.g. 2023-03-24) hit all
-- symbols equally and pass; a gap in just one symbol means our ingestion missed
-- data, and fails the build.
with d as (
    select
        symbol,
        day,
        minutes_present,
        max(minutes_present) over (partition by day) as best_coverage
    from {{ ref("fct_candles_daily") }}
    where day < (select max(day) from {{ ref("fct_candles_daily") }})
)

select * from d where minutes_present < best_coverage
