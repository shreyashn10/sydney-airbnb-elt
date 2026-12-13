{{ config(materialized='view') }}

with parsed as (
  select r.*,
         {{ safe_number('listing_id', 'bigint', 9223372036854775807) }} as listing_key,
         {{ safe_number('host_id', 'bigint', 9223372036854775807) }} as host_key,
         {{ safe_number('availability_30', 'int', 30) }} as valid_availability,
         case when trim(price) ~ '^[$]?([0-9]+|[0-9]{1,3}(,[0-9]{3})+)([.][0-9]{1,2})?$'
              then {{ safe_number("replace(replace(price, '$', ''), ',', '')", 'numeric(12,2)', '9999999999.99') }}
         end as valid_price
  from {{ source('bronze', 'airbnb_listings_raw') }} r
)
select parsed.*,
       nullif(concat_ws(',',
         case when listing_key is null then 'invalid_listing_id' end,
         case when host_key is null then 'invalid_host_id' end,
         case when nullif(trim(host_name), '') is null then 'missing_host_name' end,
         case when nullif(trim(host_since), '') is null then 'missing_host_since' end,
         case when nullif(trim(scraped_date), '') is null then 'missing_scraped_date'
              when date_trunc('month', scraped_date::date)::date <> source_month
              then 'source_month_mismatch' end
       ), '') as rejection_reason
from parsed
