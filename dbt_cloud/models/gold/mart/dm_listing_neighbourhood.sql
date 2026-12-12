{{ config(materialized='view', schema='gold') }}

with f as (
  select f.*, l.listing_neighbourhood
  from {{ ref('listing_month_with_host') }} f
  join {{ ref('dim_listing') }} l on l.listing_sk = f.listing_sk
),
monthly as (
select
  listing_neighbourhood,
  month_start,

  count(distinct host_id) as distinct_hosts,
  round(100.0 * count(distinct host_id) filter (where host_is_superhost is true)
        / nullif(count(distinct host_id), 0), 2) as superhost_rate_pct,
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
), previous as (
  select monthly.*, lag(month_start) over w as prior_month,
         lag(active_listings) over w as prior_active,
         lag(inactive_listings) over w as prior_inactive
  from monthly
  window w as (partition by listing_neighbourhood order by month_start)
)
select listing_neighbourhood, month_start, total_listings, active_listings,
       inactive_listings, active_listing_rate_pct, min_price_active, max_price_active,
       median_price_active, avg_price_active, avg_rating_active, total_stays,
       avg_est_revenue_per_active_listing, distinct_hosts, superhost_rate_pct,
       case when prior_month = month_start - interval '1 month'
            then round(100.0 * (active_listings - prior_active) / nullif(prior_active, 0), 2)
       end as pct_change_active_listings,
       case when prior_month = month_start - interval '1 month'
            then round(100.0 * (inactive_listings - prior_inactive) / nullif(prior_inactive, 0), 2)
       end as pct_change_inactive_listings
from previous
order by listing_neighbourhood, month_start
