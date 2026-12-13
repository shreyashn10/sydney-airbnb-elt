-- Check both directions so a missing fact cannot pass a uniqueness-only check.
with expected as (
  select listing_id, date_trunc('month', scraped_date)::date as month_start,
         max(scraped_date) as latest
  from {{ ref('listing_observations') }}
  group by 1, 2
),
actual as (
  select listing_id, month_start, scraped_date
  from {{ ref('fact_listings_monthly') }}
)
select e.listing_id, e.month_start from expected e
left join actual a using (listing_id, month_start)
where a.scraped_date is null or a.scraped_date <> e.latest
union all
select a.listing_id, a.month_start from actual a
left join expected e using (listing_id, month_start)
where e.listing_id is null
