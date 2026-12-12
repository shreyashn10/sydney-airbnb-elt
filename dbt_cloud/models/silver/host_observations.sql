-- Prefer the newest scrape, then the lowest listing ID for same-day conflicts.
with ranked as (
  select host_id, host_name, host_since, host_is_superhost,
         host_neighbourhood, scraped_date,
         row_number() over (
           partition by host_id, scraped_date
           order by scrape_id desc nulls last, listing_id
         ) as rn
  from {{ ref('airbnb_listings_clean') }}
  where host_id is not null and scraped_date is not null
)
select host_id, host_name, host_since, host_is_superhost,
       host_neighbourhood, scraped_date
from ranked where rn = 1
