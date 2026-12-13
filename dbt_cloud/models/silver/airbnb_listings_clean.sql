{{ config(
  materialized='incremental',
  schema='silver',
  unique_key='scraped_month',
  incremental_strategy='delete+insert',
  on_schema_change='fail'
) }}

-- Month is the replacement partition. Observation identity remains listing + date.
with bronze_all as (
  select *, date_trunc('month', scraped_date::date)::date as scraped_month
  from {{ ref('listing_validation') }}
  where rejection_reason is null
),
batches as (
  select scraped_month, max(ingested_at) as batch_ts,
         count(distinct (listing_key, scraped_date::date)) as expected_rows
  from bronze_all
  group by scraped_month
),
{% if is_incremental() %}
processed as (
  select scraped_month, max(batch_ts) as batch_ts, count(*) as actual_rows
  from {{ this }} group by scraped_month
),
{% endif %}
pending as (
  select b.scraped_month, b.batch_ts
  from batches b
  {% if is_incremental() %}
  left join processed p using (scraped_month)
  where p.scraped_month is null or p.batch_ts is distinct from b.batch_ts
     or p.actual_rows <> b.expected_rows
  order by b.scraped_month
  limit 1
  {% endif %}
),
filtered as (
  select b.*, p.batch_ts from bronze_all b join pending p using (scraped_month)
),
typed as (
  select
      scraped_month, batch_ts,
      listing_key                               as listing_id,
      {{ safe_number('scrape_id', 'bigint', 9223372036854775807) }}                                as scrape_id,
      scraped_date::date              as scraped_date,

      host_key                                  as host_id,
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
      {{ safe_number('accommodates') }}                    as accommodates,

      valid_price as price,

      case lower(trim(has_availability))
        when 't' then true when 'true' then true
        when 'y' then true when 'yes' then true
        when '1' then true else false end             as has_availability,

      valid_availability                 as availability_30,
      {{ safe_number('number_of_reviews') }}               as number_of_reviews,

      {{ safe_number('review_scores_rating', 'numeric(5,2)', '999.99') }}          as review_scores_rating,
      {{ safe_number('review_scores_accuracy', 'numeric(5,2)', '999.99') }}        as review_scores_accuracy,
      {{ safe_number('review_scores_cleanliness', 'numeric(5,2)', '999.99') }}     as review_scores_cleanliness,
      {{ safe_number('review_scores_checkin', 'numeric(5,2)', '999.99') }}         as review_scores_checkin,
      {{ safe_number('review_scores_communication', 'numeric(5,2)', '999.99') }}   as review_scores_communication,
      {{ safe_number('review_scores_value', 'numeric(5,2)', '999.99') }}           as review_scores_value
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
        (availability_30 is null),
        scrape_id desc nulls last,
        to_jsonb(t)::text
    ) as rn
  from typed t
)

select
  scraped_month, batch_ts,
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
