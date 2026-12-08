{{ config(materialized="table") }}

-- A USD/THB rate for every day crypto trades. BOT publishes on Thai business days
-- only, so weekends and holidays carry the last published rate forward; the rate's
-- own date is kept so the dashboard can say which day it came from.
-- Assumes 1 USDT = 1 USD (USDT trades within a fraction of a percent of the dollar).
with crypto_days as (
    select distinct day from {{ ref("fct_candles_daily") }}
),

-- BOT dates are in the spine too, so a holiday on the first crypto day (1 Jan) can
-- still pick up the last rate published before it.
spine as (
    select day from crypto_days
    union distinct
    select rate_date as day from {{ ref("stg_fx_usd_thb") }}
),

filled as (
    select
        s.day,
        last_value(fx.usd_thb ignore nulls) over w   as usd_thb,
        last_value(fx.rate_date ignore nulls) over w as rate_date,
        fx.usd_thb is not null                       as is_published
    from spine as s
    left join {{ ref("stg_fx_usd_thb") }} as fx on fx.rate_date = s.day
    window w as (order by s.day rows between unbounded preceding and current row)
)

select f.*
from filled as f
inner join crypto_days as c on c.day = f.day
