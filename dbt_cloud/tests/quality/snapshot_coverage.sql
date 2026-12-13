{{ config(severity='error' if var('require_history', false) else 'warn') }}
-- Each entity's last observed date per month should have one snapshot version.
with expected as (
  select 'host' as kind, host_id as id, max(scraped_date) as observed
  from {{ ref('host_observations') }} group by host_id, date_trunc('month', scraped_date)
  union all
  select 'listing', listing_id, max(scraped_date)
  from {{ ref('listing_observations') }} group by listing_id, date_trunc('month', scraped_date)
), actual as (
  select 'host' as kind, host_id as id, scraped_date as observed from {{ ref('host_snapshot') }}
  union all
  select 'listing', listing_id, scraped_date from {{ ref('listing_snapshot') }}
)
select * from expected except all select * from actual
