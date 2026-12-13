-- Rejected observations must never create a clean key without an eligible source.
select c.listing_id, c.scraped_date
from {{ ref('airbnb_listings_clean') }} c
where not exists (
    select 1 from {{ ref('listing_validation') }} v
    where v.rejection_reason is null
      and v.source_month = c.scraped_month
      and v.listing_key = c.listing_id
      and v.scraped_date::date = c.scraped_date
)
