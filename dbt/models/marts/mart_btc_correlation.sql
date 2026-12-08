{{ config(materialized="table") }}

-- How closely each market moves with Bitcoin: Pearson correlation of daily log
-- returns over the last 90 and 365 days.
with r as (
    select symbol, day, log_return from {{ ref("mart_daily_returns") }} where log_return is not null
),

paired as (
    select a.symbol, a.day, a.log_return as ret, b.log_return as btc_ret
    from r as a
    inner join r as b on a.day = b.day and b.symbol = 'BTCUSDT'
    where a.symbol != 'BTCUSDT'
),

latest as (select max(day) as d from r)

select
    symbol,
    corr(case when day > {{ dbt.dateadd("day", -90, "(select d from latest)") }} then ret end,
         case when day > {{ dbt.dateadd("day", -90, "(select d from latest)") }} then btc_ret end)  as corr_90d,
    corr(case when day > {{ dbt.dateadd("day", -365, "(select d from latest)") }} then ret end,
         case when day > {{ dbt.dateadd("day", -365, "(select d from latest)") }} then btc_ret end) as corr_365d,
    count(*) as days_observed
from paired
group by 1
