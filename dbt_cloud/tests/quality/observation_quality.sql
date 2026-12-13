select listing_id, scraped_date
from {{ ref('airbnb_listings_clean') }}
where listing_id is null or host_id is null or scraped_date is null
   or availability_30 not between 0 and 30 or price < 0
   or nullif(trim(host_name), '') is null or nullif(trim(host_since), '') is null
