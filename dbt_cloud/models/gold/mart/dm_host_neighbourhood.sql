{{ config(materialized='view', schema='gold') }}

with base as (
  select f.host_id, f.month_start,
         coalesce(d.lga_name, 'Unknown') as host_neighbourhood_lga,
         coalesce(f.has_availability, false) as is_active,
         case when f.has_availability then
           greatest(0, 30 - coalesce(f.availability_30, 0)) * f.price
         else 0 end as est_revenue_active_listing
  from {{ ref('listing_month_with_host') }} f
  left join {{ ref('dim_lga') }} d on d.lga_code_2016 = f.host_lga_code
)

-- 5) Aggregate to host_neighbourhood_lga × month
select
  host_neighbourhood_lga,
  month_start,
  count(distinct host_id)::int                                              as distinct_hosts,
  avg(est_revenue_active_listing) filter (where is_active)::numeric(14,2)  as avg_est_revenue_per_active_listing,
  case when count(distinct host_id) = 0 then 0
       else (sum(est_revenue_active_listing) filter (where is_active)
             / count(distinct host_id))::numeric(14,2)
  end                                                                      as est_revenue_per_host
from base
group by 1,2
order by 1,2