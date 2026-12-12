{{ config(materialized='view', schema='gold') }}

-- 1) Host attributes as-of each month (SCD2 from host_snapshot)
with host_month as (
  select *
  from (
    select
      host_id,
      date_trunc('month', coalesce(scraped_date, dbt_valid_from::date))::date as month_start,
      lower(trim(host_neighbourhood)) as host_neighbourhood_norm,
      coalesce(scraped_ts, dbt_valid_from) as version_ts,
      row_number() over (
        partition by host_id,
                     date_trunc('month', coalesce(scraped_date, dbt_valid_from::date))::date
        order by coalesce(scraped_ts, dbt_valid_from) desc
      ) as rn
    from {{ ref('host_snapshot') }}
    where host_id is not null
  ) s
  where rn = 1
),

-- 2) LGA mapping bridge (suburb to LGA); normalize for joins
bridge as (
  select
    lga_code_2016,
    lower(trim(suburb_name)) as suburb_name_norm,
    lower(trim(lga_name))    as lga_name_norm
  from {{ ref('lga_suburb_bridge') }}   
),

-- 3) Optional LGA lookup for readable names
lga_dim as (
  select
    lga_code_2016,
    lga_name
  from {{ ref('dim_lga') }}
),

-- 4) Fact + host SCD month + bridge to LGA
base as (
  select
    f.listing_id,
    f.host_id,
    f.month_start,
    f.price,
    f.has_availability,
    f.availability_30,

    coalesce(ld.lga_name, 'Unknown') as host_neighbourhood_lga,

    case when coalesce(f.has_availability, false)
         then greatest(0, 30 - coalesce(f.availability_30, 0)) * f.price
         else 0 end as est_revenue_active_listing,

    coalesce(f.has_availability, false) as is_active
  from {{ ref('fact_listings_monthly') }} f
  join host_month hm
    on hm.host_id     = f.host_id
   and hm.month_start = f.month_start

  left join bridge b_sub
    on b_sub.suburb_name_norm = hm.host_neighbourhood_norm

  left join bridge b_lga
    on b_lga.lga_name_norm = hm.host_neighbourhood_norm
   and b_sub.suburb_name_norm is null

  left join lga_dim ld
    on ld.lga_code_2016 = coalesce(b_sub.lga_code_2016, b_lga.lga_code_2016)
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