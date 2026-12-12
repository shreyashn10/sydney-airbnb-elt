with expected as (
  select month_start, count(*) as listings,
         sum(estimated_nights) as nights
  from {{ ref('fact_listings_monthly') }} group by month_start
), actual as (
  select 'property' as mart, month_start, sum(total_listings) as listings, sum(total_stays) as nights
  from {{ ref('dm_property_type') }} group by month_start
  union all
  select 'neighbourhood', month_start, sum(total_listings), sum(total_stays)
  from {{ ref('dm_listing_neighbourhood') }} group by month_start
)
select e.month_start from expected e
left join actual a on e.month_start = a.month_start
group by e.month_start
having count(a.mart) <> 2 or count(*) filter (
  where e.listings is distinct from a.listings or e.nights is distinct from a.nights
) > 0
