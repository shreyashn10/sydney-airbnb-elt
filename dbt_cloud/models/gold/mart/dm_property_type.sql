{{ config(materialized='view', schema='gold') }}

-- Only process months that exist in the fact
with months as (
  select distinct month_start
  from {{ ref('fact_listings_monthly') }}
),

-- Latest LISTING snapshot for each listing × month (just needed cols)
ls_month as (
  select distinct on (listing_id, month_start)
    listing_id,
    month_start,
    has_availability,
    availability_30
  from (
    select
      ls.listing_id,
      date_trunc('month', coalesce(ls.scraped_date, ls.dbt_valid_from::date))::date as month_start,
      ls.has_availability,
      ls.availability_30,
      coalesce(ls.scraped_ts, ls.dbt_valid_from) as ts_eff
    from {{ ref('listing_snapshot') }} ls
    join months m
      on m.month_start = date_trunc('month', coalesce(ls.scraped_date, ls.dbt_valid_from::date))::date
  ) s
  order by listing_id, month_start, ts_eff desc
),

-- Latest HOST snapshot for each host × month (superhost only)
host_month as (
  select distinct on (host_id, month_start)
    host_id,
    month_start,
    host_is_superhost
  from (
    select
      hs.host_id,
      date_trunc('month', coalesce(hs.scraped_date, hs.dbt_valid_from::date))::date as month_start,
      hs.host_is_superhost,
      coalesce(hs.scraped_ts, hs.dbt_valid_from) as ts_eff
    from {{ ref('host_snapshot') }} hs
    join months m
      on m.month_start = date_trunc('month', coalesce(hs.scraped_date, hs.dbt_valid_from::date))::date
  ) h
  order by host_id, month_start, ts_eff desc
),

-- Latest review score in the month (ratings only; restricted to fact months)
ratings_month as (
  select distinct on (listing_id, month_start)
    listing_id,
    month_start,
    review_scores_rating
  from (
    select
      a.listing_id,
      date_trunc('month', a.scraped_date)::date as month_start,
      a.review_scores_rating,
      a.scraped_date,  -- tie-breaker with scrape_id
      a.scrape_id
    from {{ ref('airbnb_listings_clean') }} a
    join months m
      on m.month_start = date_trunc('month', a.scraped_date)::date
  ) r
  order by listing_id, month_start, scraped_date desc, scrape_id desc
),

-- Dim for grouping (only needed cols)
dl as (
  select listing_id, property_type, room_type, accommodates
  from {{ ref('dim_listing') }}
),

-- Enrich the fact with month-aligned snapshots (push filters early, no extra cols)
f_enriched as (
  select
    f.listing_id,
    f.host_id,
    f.month_start,
    f.price,
    dl.property_type,
    dl.room_type,
    dl.accommodates,
    lm.has_availability,
    lm.availability_30,
    rm.review_scores_rating,
    hm.host_is_superhost,
    -- robust boolean: accept 't'/'true'/true as active
    case
      when lm.has_availability in ('t', 'true') then true
      when lm.has_availability = true then true
      else false
    end as is_active
  from {{ ref('fact_listings_monthly') }} f
  join dl
    on dl.listing_id = f.listing_id
  left join ls_month lm
    on lm.listing_id  = f.listing_id
   and lm.month_start = f.month_start
  left join ratings_month rm
    on rm.listing_id  = f.listing_id
   and rm.month_start = f.month_start
  left join host_month hm
    on hm.host_id     = f.host_id
   and hm.month_start = f.month_start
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
    sum( greatest(0, 30 - coalesce(availability_30,0)) )
      filter (where is_active)                                        as total_stays,
    avg( greatest(0, 30 - coalesce(availability_30,0)) * price )
      filter (where is_active)::numeric(14,2)                         as avg_est_revenue_per_active_listing
  from f_enriched
  group by 1,2,3,4
),

-- Month-over-month % change
final as (
  select
    property_type,
    room_type,
    accommodates,
    month_start,

    total_listings,
    active_listings,
    inactive_listings,
    active_listing_rate_pct,

    min_price_active,
    max_price_active,
    median_price_active,
    avg_price_active,

    distinct_hosts,
    superhost_rate_pct,
    avg_rating_active,
    total_stays,
    avg_est_revenue_per_active_listing,

    case
      when lag(active_listings) over (partition by property_type, room_type, accommodates order by month_start) > 0
        then round(
          100.0 * (active_listings
                 - lag(active_listings) over (partition by property_type, room_type, accommodates order by month_start))
          / lag(active_listings)  over (partition by property_type, room_type, accommodates order by month_start)
        , 2)
      else null
    end as pct_change_active_listings,

    case
      when lag(inactive_listings) over (partition by property_type, room_type, accommodates order by month_start) > 0
        then round(
          100.0 * (inactive_listings
                 - lag(inactive_listings) over (partition by property_type, room_type, accommodates order by month_start))
          / lag(inactive_listings) over (partition by property_type, room_type, accommodates order by month_start)
        , 2)
      else null
    end as pct_change_inactive_listings
  from agg
)

select *
from final
order by property_type, room_type, accommodates, month_start