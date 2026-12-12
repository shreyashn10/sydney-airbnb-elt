{{ config(materialized='view', schema='gold') }}

with f_enriched as (
  select f.*, l.property_type, l.room_type, l.accommodates,
         coalesce(f.has_availability, false) as is_active
  from {{ ref('listing_month_with_host') }} f
  join {{ ref('dim_listing') }} l on l.listing_sk = f.listing_sk
),

-- Aggregate to property_type × room_type × accommodates × month
agg as (
  select
    property_type,
    room_type,
    accommodates,
    month_start,

    count(*)::int                                                     as total_listings,
    count(*) filter (where is_active)::int                            as active_listings,
    count(*) filter (where not is_active)::int                        as inactive_listings,

    case when count(*) = 0 then 0
         else round(100.0 * count(*) filter (where is_active) / count(*), 2)
    end                                                               as active_listing_rate_pct,

    -- price stats for ACTIVE listings only
    min(price) filter (where is_active)                               as min_price_active,
    max(price) filter (where is_active)                               as max_price_active,
    percentile_cont(0.5) within group (order by price)
      filter (where is_active)                                        as median_price_active,
    avg(price) filter (where is_active)::numeric(12,2)                as avg_price_active,

    -- distinct hosts + superhost rate
    count(distinct host_id)                                           as distinct_hosts,
    case when count(distinct host_id) = 0 then 0
         else round(
           100.0 * count(distinct host_id) filter (where host_is_superhost is true)
           / count(distinct host_id)
         , 2)
    end                                                               as superhost_rate_pct,

    -- quality (active only)
    avg(review_scores_rating) filter (where is_active)                as avg_rating_active,

    -- stays & revenue (active only)
    sum( estimated_nights )
      filter (where is_active)                                        as total_stays,
    avg( estimated_nights * price )
      filter (where is_active)::numeric(14,2)                         as avg_est_revenue_per_active_listing
  from f_enriched
  group by 1,2,3,4
),

-- A missing calendar month has no comparable baseline.
final as (
  select agg.*,
    case when lag(month_start) over w = month_start - interval '1 month'
      then round(100.0 * (active_listings - lag(active_listings) over w)
                 / nullif(lag(active_listings) over w, 0), 2)
    end as pct_change_active_listings,
    case when lag(month_start) over w = month_start - interval '1 month'
      then round(100.0 * (inactive_listings - lag(inactive_listings) over w)
                 / nullif(lag(inactive_listings) over w, 0), 2)
    end as pct_change_inactive_listings
  from agg
  window w as (partition by property_type, room_type, accommodates order by month_start)
)
select * from final
order by property_type, room_type, accommodates, month_start
