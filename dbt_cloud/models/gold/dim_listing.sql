-- Derive history from every observation so skipped snapshot runs cannot erase versions.
select o.*,
       cast(o.listing_id as text) || ':' || cast(o.scraped_date as text) as listing_sk,
       o.scraped_date as valid_from,
       lead(o.scraped_date) over (partition by o.listing_id order by o.scraped_date) as valid_to,
       geo.lga_code_2016 as listing_lga_code,
       coalesce(geo.status, 'unmapped') as listing_geo_status
from {{ ref('listing_observations') }} o
left join {{ ref('listing_geo_lookup') }} geo
  on geo.place = lower(trim(o.listing_neighbourhood))
