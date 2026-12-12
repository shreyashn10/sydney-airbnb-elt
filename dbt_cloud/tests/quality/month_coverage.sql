-- Permit an unfinished monthly load, but no gaps from the first expected month.
with months as (
  select distinct month_start from {{ ref('fact_listings_monthly') }}
)
select min(month_start) as first_month, max(month_start) as last_month
from months
having count(*) = 0 or min(month_start) <> date '2020-05-01'
    or count(*) <> (extract(year from max(month_start)) - 2020) * 12
                  + extract(month from max(month_start)) - 4
