{{ config(materialized='view') }}

-- One row per observed listing-month, including unresolved locations.
select f.*, h.host_is_superhost, h.host_neighbourhood,
       h.host_lga_code, coalesce(h.host_geo_status, 'unmapped') as host_geo_status
from {{ ref('fact_listings_monthly') }} f
left join {{ ref('dim_host') }} h on h.host_sk = f.host_sk
