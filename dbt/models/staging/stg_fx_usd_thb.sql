{{ config(materialized="table") }}

-- One row per Thai business day. BOT may revise a recent day; the latest load wins.
select
    period          as rate_date,
    mid_rate        as usd_thb,
    buying_transfer as usd_thb_buying,
    selling         as usd_thb_selling
from {{ source("bronze", "fx_usd_thb") }}
where currency = 'USD'
qualify row_number() over (partition by period order by ingested_at desc) = 1
