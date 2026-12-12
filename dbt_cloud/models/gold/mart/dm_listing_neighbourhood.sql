{{ config(materialized='view', schema='gold') }}

-- 1) Latest snapshot per listing *within the month* for status fields
with ls_month as (
  select *
  from (
    select
      listing_id,
      date_trunc('month', coalesce(scraped_date, dbt_valid_from::date))::date as month_start,
      has_availability,
      availability_30,
      row_number() over (
        partition by listing_id,
                     date_trunc('month', coalesce(scraped_date, dbt_valid_from::date))::date
        order by coalesce(scraped_ts, dbt_valid_from) desc
      ) as rn
    from {{ ref('listing_snapshot') }}
  ) s
  where rn = 1
),

-- 2) latest silver record per listing within the month
ratings_month as (
  select *
  from (
    select
      listing_id,
      date_trunc('month', scraped_date)::date as month_start,
      review_scores_rating,
      row_number() over (
        partition by listing_id, date_trunc('month', scraped_date)::date
        order by scraped_date desc, scrape_id desc
      ) as rn
    from {{ ref('airbnb_listings_clean') }}
  ) r
  where rn = 1
),

-- 3) Bring listing attributes (neighbourhood) from dim_listing
dl as (
  select listing_id, listing_neighbourhood
  from {{ ref('dim_listing') }}
),

-- 4) Join to fact + enrich
f as (
  select
    f.listing_id,
    f.month_start,
    f.price,
    dl.listing_neighbourhood,
    lm.has_availability,
    lm.availability_30,
    rm.review_scores_rating
  from {{ ref('fact_listings_monthly') }} f
  join dl on dl.listing_id = f.listing_id
  left join ls_month lm
    on lm.listing_id = f.listing_id
   and lm.month_start = f.month_start           -- SCD alignment by month
  left join ratings_month rm
    on rm.listing_id = f.listing_id
   and rm.month_start = f.month_start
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