{% snapshot listing_snapshot %}

{{
  config(
    target_schema='snapshots',
    unique_key='listing_id',
    strategy='timestamp',
    updated_at='scraped_ts',         
    invalidate_hard_deletes=True
  )
}}

with src as (
  select
    listing_id,
    host_id,
    property_type,
    room_type,
    accommodates,
    price,
    lower(trim(listing_neighbourhood)) as listing_neighbourhood,
    availability_30,
    has_availability,
    scraped_date,
    review_scores_rating,
    scraped_date::timestamp as scraped_ts   
  from {{ ref('airbnb_listings_clean') }}
  where listing_id is not null
),

dedup as (
  select distinct
    listing_id,
    host_id,
    property_type,
    room_type,
    accommodates,
    price,
    listing_neighbourhood,
    availability_30,
    has_availability,  
    review_scores_rating,
    scraped_date,
    scraped_ts                                  
  from src
)

select * from dedup

{% endsnapshot %}