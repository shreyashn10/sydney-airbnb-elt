select listing_id, month_start from {{ ref('fact_listings_monthly') }}
where estimated_nights is distinct from
  case when has_availability and availability_30 between 0 and 30
       then 30 - availability_30 end
