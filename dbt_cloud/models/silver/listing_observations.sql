select listing_id, host_id,
       -- Align legacy dwelling labels with room-specific labels introduced in August.
       case when property_type in (
         'apartment', 'house', 'townhouse', 'guest suite', 'guesthouse',
         'condominium', 'villa', 'loft', 'bungalow', 'cottage', 'serviced apartment',
         'cabin', 'chalet', 'resort', 'hostel', 'boutique hotel', 'hotel', 'bed and breakfast'
       ) then case
         when property_type in ('resort', 'hostel', 'boutique hotel', 'hotel')
              and room_type in ('private room','hotel room') then 'room in ' || property_type
         when room_type = 'entire home/apt' then 'entire ' || property_type
         when room_type in ('private room', 'shared room') then room_type || ' in ' || property_type
         else property_type end
       else property_type end as property_type, room_type, accommodates,
       lower(trim(listing_neighbourhood)) as listing_neighbourhood,
       price, has_availability, availability_30, review_scores_rating, scraped_date
from {{ ref('airbnb_listings_clean') }}
where listing_id is not null and scraped_date is not null
