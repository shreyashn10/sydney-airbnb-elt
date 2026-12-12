{{ config(materialized='table', schema='gold') }}

with ls as (  
  select
    listing_id,
    host_id,
    price,
    has_availability,
    availability_30,
    scraped_date,
    scraped_ts,
    dbt_valid_from,
    dbt_valid_to
  from {{ ref('listing_snapshot') }}
),

-- Derive the month key; prefer the explicit scraped_date when present,
-- otherwise fall back to dbt_valid_from (snapshot version start)
with_month as (
  select
    listing_id,
    host_id,
    date_trunc('month', coalesce(scraped_date, dbt_valid_from::date))::date as month_start,
    price,
    has_availability,
    availability_30,
    scraped_date,
    scraped_ts
  from ls
),

-- If multiple versions exist for the same listing/host/month, keep the latest version
ranked as (
  select
    listing_id,
    host_id,
    month_start,
    price,
    has_availability,
    availability_30,
    row_number() over (
      partition by listing_id, host_id, month_start
      order by scraped_ts desc, scraped_date desc
    ) as rn
  from with_month
)

select
  listing_id,
  host_id,
  month_start,
  price,
  has_availability,
  availability_30
from ranked
where rn = 1