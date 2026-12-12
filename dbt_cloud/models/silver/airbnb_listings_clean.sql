{{ config(
  materialized='incremental',
  schema='silver',
  unique_key=['listing_id','scraped_date'],
  incremental_strategy='merge',
  on_schema_change='sync_all_columns'
) }}

-- 0) Bring in all bronze rows with a derived scraped_month
with bronze_all as (
  select
    *,
    date_trunc('month', to_date(scraped_date, 'YYYY-MM-DD')) as scraped_month
  from {{ source('bronze', 'airbnb_listings_raw') }}
  where host_name is not null
    and host_since is not null
),

-- 1) Which months are already present in Silver?
silver_months as (
  {% if is_incremental() %}
    select distinct date_trunc('month', scraped_date) as scraped_month
    from {{ this }}
  {% else %}
    -- On the very first run, Silver is empty
    select null::date as scraped_month limit 0
  {% endif %}
),

-- 2) Count rows per month in Bronze
bronze_month_counts as (
  select scraped_month, count(*) as n
  from bronze_all
  group by 1
),

-- 3) Months pending = Bronze months not yet in Silver
pending_months as (
  select b.scraped_month, b.n
  from bronze_month_counts b
  left join silver_months s
    on s.scraped_month = b.scraped_month
  where s.scraped_month is null
),

-- 4) Choose the winner:
--    If there are pending months, pick the one with the highest count (tie → latest).
--    If no pending months, yield no winner -> model becomes a no-op (no new rows).
winner_month as (
  select scraped_month
  from pending_months
  order by n desc, scraped_month desc
  limit 1
),

-- 5) Keep only rows for the winner month
filtered as (
  select *
  from bronze_all
  where scraped_month = (select scraped_month from winner_month)
),

-- 6) Your existing typing/cleaning on the filtered dataset
typed as (
  select
      listing_id::bigint                               as listing_id,
      scrape_id::bigint                                as scrape_id,
      to_date(scraped_date, 'YYYY-MM-DD')              as scraped_date,

      host_id::bigint                                  as host_id,
      nullif(trim(host_name), '')                      as host_name,
      host_since,

      case lower(trim(host_is_superhost))
        when 't' then true when 'true' then true
        when 'y' then true when 'yes' then true
        when '1' then true else false end             as host_is_superhost,

      nullif(trim(host_neighbourhood), '')             as host_neighbourhood,
      nullif(trim(listing_neighbourhood), '')          as listing_neighbourhood,

      lower(trim(property_type))                       as property_type,
      lower(trim(room_type))                           as room_type,
      nullif(accommodates, '')::int                    as accommodates,

      replace(replace(replace(price, '$', ''), ',', ''), ' ', '')::numeric(12,2) as price,

      case lower(trim(has_availability))
        when 't' then true when 'true' then true
        when 'y' then true when 'yes' then true
        when '1' then true else false end             as has_availability,

      nullif(availability_30, '')::int                 as availability_30,
      nullif(number_of_reviews, '')::int               as number_of_reviews,

      nullif(review_scores_rating, '')::numeric(5,2)          as review_scores_rating,
      nullif(review_scores_accuracy, '')::numeric(5,2)        as review_scores_accuracy,
      nullif(review_scores_cleanliness, '')::numeric(5,2)     as review_scores_cleanliness,
      nullif(review_scores_checkin, '')::numeric(5,2)         as review_scores_checkin,
      nullif(review_scores_communication, '')::numeric(5,2)   as review_scores_communication,
      nullif(review_scores_value, '')::numeric(5,2)           as review_scores_value
  from filtered
),

ranked as (
  select
    t.*,
    row_number() over (
      partition by listing_id, scraped_date
      order by
        (property_type is null),
        (room_type is null),
        (listing_neighbourhood is null),
        (accommodates is null),
        (price is null),
        listing_id asc
    ) as rn
  from typed t
)

select
  listing_id,
  scrape_id,
  scraped_date,
  host_id,
  host_name,
  host_since,
  host_is_superhost,
  host_neighbourhood,
  listing_neighbourhood,
  property_type,
  room_type,
  accommodates,
  price,
  has_availability,
  availability_30,
  number_of_reviews,
  review_scores_rating,
  review_scores_accuracy,
  review_scores_cleanliness,
  review_scores_checkin,
  review_scores_communication,
  review_scores_value
from ranked
where rn = 1