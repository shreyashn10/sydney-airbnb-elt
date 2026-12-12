{{ config(materialized='view', schema='gold') }}

with f as (
  select f.*, l.listing_neighbourhood
  from {{ ref('fact_listings_monthly') }} f
  join {{ ref('dim_listing') }} l on l.listing_sk = f.listing_sk
)

-- 5) Aggregate to neighbourhood/month
select
  listing_neighbourhood,
  month_start,

  count(*)::int                                           as total_listings,
  count(*) filter (where coalesce(has_availability,false))::int as active_listings,
  count(*) filter (where not coalesce(has_availability,false))::int as inactive_listings,
  case when count(*)=0 then 0
       else round(
         100.0 * count(*) filter (where coalesce(has_availability,false)) / count(*)
       ,2) end                                            as active_listing_rate_pct,

  min(price) filter (where has_availability = true)       as min_price_active,
  max(price) filter (where has_availability = true)       as max_price_active,
  percentile_cont(0.5) within group (order by price)
       filter (where coalesce(has_availability,false))    as median_price_active,
  avg(price) filter (where coalesce(has_availability,false))::numeric(12,2) as avg_price_active,

  avg(review_scores_rating) filter (where coalesce(has_availability,false)) as avg_rating_active,

  sum( greatest(0, 30 - coalesce(availability_30,0)) ) filter (where coalesce(has_availability,false))    as total_stays,

  avg( greatest(0, 30 - coalesce(availability_30,0)) * price )  filter (where coalesce(has_availability,false))::numeric(14,2) as avg_est_revenue_per_active_listing
from f
group by 1,2
order by 1,2