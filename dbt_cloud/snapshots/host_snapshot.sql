{% snapshot host_snapshot %}
{{ config(target_schema='snapshots', unique_key='host_id', strategy='timestamp', updated_at='scraped_ts', invalidate_hard_deletes=True) }}

with base as (
  select
    host_id,
    host_name,
    host_since,
    host_is_superhost,
    host_neighbourhood,
    scraped_date,
    scraped_date::timestamp as scraped_ts
  from {{ ref('airbnb_listings_clean') }}
  where host_id is not null
),
monthly as (
  select
    host_id,
    host_name,
    host_since,
    host_is_superhost,
    host_neighbourhood,
    date_trunc('month', scraped_date)::date as month_start,
    scraped_date,
    scraped_ts,
    row_number() over (
      partition by host_id, date_trunc('month', scraped_date)
      order by scraped_date desc, scraped_ts desc
    ) as rn
  from base
)
select
  host_id,
  host_name,
  host_since,
  host_is_superhost,
  host_neighbourhood,
  month_start,
  scraped_date,
  scraped_ts
from monthly
where rn = 1

{% endsnapshot %}