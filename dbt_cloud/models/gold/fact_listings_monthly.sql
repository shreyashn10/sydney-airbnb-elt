with ranked as (
  select o.*, date_trunc('month', scraped_date)::date as month_start,
         row_number() over (
           partition by listing_id, date_trunc('month', scraped_date)
           order by scraped_date desc
         ) as rn
  from {{ ref('listing_observations') }} o
)
select r.listing_id, r.host_id, r.month_start, r.scraped_date,
       l.listing_sk, h.host_sk, r.price, r.has_availability,
       coalesce(r.price > 10000, false) as price_review_required,
       r.availability_30, r.review_scores_rating,
       case when r.has_availability and r.availability_30 between 0 and 30
            then 30 - r.availability_30 end as estimated_nights
from ranked r
left join {{ ref('dim_listing') }} l
  on l.listing_id = r.listing_id and r.scraped_date >= l.valid_from
 and (l.valid_to is null or r.scraped_date < l.valid_to)
left join {{ ref('dim_host') }} h
  on h.host_id = r.host_id and r.scraped_date >= h.valid_from
 and (h.valid_to is null or r.scraped_date < h.valid_to)
where r.rn = 1
