-- Derive history from every observation so skipped snapshot runs cannot erase versions.
select o.*,
       cast(o.host_id as text) || ':' || cast(o.scraped_date as text) as host_sk,
       o.scraped_date as valid_from,
       lead(o.scraped_date) over (partition by o.host_id order by o.scraped_date) as valid_to,
       geo.lga_code_2016 as host_lga_code,
       case when nullif(trim(o.host_neighbourhood), '') is null then 'missing'
            else coalesce(geo.status, 'unmapped') end as host_geo_status
from {{ ref('host_observations') }} o
left join {{ ref('geo_lookup') }} geo
  on geo.place = lower(trim(o.host_neighbourhood))
