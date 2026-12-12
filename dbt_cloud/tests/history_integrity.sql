-- Every fact must match exactly one valid version of each dimension.
with checks as (
  select f.listing_id, f.month_start
  from {{ ref('fact_listings_monthly') }} f
  left join {{ ref('dim_listing') }} l on f.listing_sk = l.listing_sk
  left join {{ ref('dim_host') }} h on f.host_sk = h.host_sk
  group by f.listing_id, f.month_start
  having count(*) <> 1 or count(*) filter (
    where l.listing_id = f.listing_id and h.host_id = f.host_id
      and f.scraped_date >= l.valid_from and (l.valid_to is null or f.scraped_date < l.valid_to)
      and f.scraped_date >= h.valid_from and (h.valid_to is null or f.scraped_date < h.valid_to)
  ) <> 1
)
select * from checks
