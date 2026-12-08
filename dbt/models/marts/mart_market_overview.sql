{{ config(materialized="table") }}

-- One row per market: the dashboard's headline table.
with r as (select * from {{ ref("mart_daily_returns") }}),

latest as (
    select * from r
    qualify row_number() over (partition by symbol order by day desc) = 1
),

ago as (
    select
        l.symbol,
        max(case when r.day = {{ dbt.dateadd("day", -1, "l.day") }} then r.close end)  as close_1d,
        max(case when r.day = {{ dbt.dateadd("day", -7, "l.day") }} then r.close end)  as close_7d,
        max(case when r.day = {{ dbt.dateadd("day", -30, "l.day") }} then r.close end) as close_30d,
        max(case when r.day = {{ dbt.dateadd("day", -365, "l.day") }} then r.close end) as close_365d,
        min(r.drawdown)                                                                as max_drawdown,
        max(r.close)                                                                   as all_time_high_close
    from latest as l
    inner join r on r.symbol = l.symbol
    group by 1
)

select
    l.symbol,
    replace(l.symbol, 'USDT', '')          as asset,
    l.day                                  as as_of_day,
    l.close                                as last_close,
    l.close / a.close_1d - 1               as change_1d,
    l.close / a.close_7d - 1               as change_7d,
    l.close / a.close_30d - 1              as change_30d,
    l.close / a.close_365d - 1             as change_365d,
    l.volatility_30d,
    l.avg_quote_volume_30d,
    l.drawdown                             as current_drawdown,
    a.max_drawdown,
    a.all_time_high_close,
    case when l.symbol = 'BTCUSDT' then 1.0 else c.corr_90d end as btc_corr_90d,
    fx.usd_thb,
    fx.rate_date                           as usd_thb_rate_date,
    l.close * fx.usd_thb                   as last_close_thb
from latest as l
inner join ago as a on a.symbol = l.symbol
left join {{ ref("mart_btc_correlation") }} as c on c.symbol = l.symbol
left join {{ ref("fct_usd_thb_daily") }} as fx on fx.day = l.day
