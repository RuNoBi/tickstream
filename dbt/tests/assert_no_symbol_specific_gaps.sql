-- Every market should have (almost) as many minutes in a day as the best-covered
-- market that day.
--   * Exchange-wide pauses (Binance maintenance, e.g. 2023-03-24) hit all symbols
--     equally, so they pass.
--   * The source itself has rare one-minute holes (e.g. SOLUSDT 2023-02-14 has
--     1,439 rows in Binance's own archive) and markets can resume a minute apart
--     after maintenance (2021-04-25). Up to {{ var("gap_tolerance_minutes", 2) }} minutes is tolerated.
--   * Anything larger in a single symbol means ingestion missed data: fail.
with d as (
    select
        symbol,
        day,
        minutes_present,
        max(minutes_present) over (partition by day) as best_coverage
    from {{ ref("fct_candles_daily") }}
    where day < (select max(day) from {{ ref("fct_candles_daily") }})
)

select * from d
where best_coverage - minutes_present > {{ var("gap_tolerance_minutes", 2) }}
