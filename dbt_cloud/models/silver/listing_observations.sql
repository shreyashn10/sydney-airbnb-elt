select listing_id, host_id, property_type, room_type, accommodates,
       lower(trim(listing_neighbourhood)) as listing_neighbourhood,
       price, has_availability, availability_30, review_scores_rating, scraped_date
from {{ ref('airbnb_listings_clean') }}
where listing_id is not null and scraped_date is not null
