{{ config(materialized='table') }}

with src as (
  select
    listing_id,
    host_id,
    property_type,
    room_type,
    listing_neighbourhood,
    accommodates,
    dbt_valid_from
  from {{ ref('listing_snapshot') }}
  where dbt_valid_to is null              -- current SCD row
    and listing_id is not null
    and host_id is not null
),

-- If (for any reason) multiple current rows exist, prefer non-null attributes, then recency.
ranked as (
  select
    listing_id,
    host_id,
    property_type,
    room_type,
    accommodates,
    listing_neighbourhood,
    row_number() over (
      partition by listing_id
      order by
        (property_type is null),
        (room_type is null),
        (listing_neighbourhood is null),
        (accommodates is null),
        dbt_valid_from desc
    ) as rn
  from src
)

select
  listing_id,
  host_id,
  property_type,
  room_type,
  accommodates,
  listing_neighbourhood
from ranked
where rn = 1