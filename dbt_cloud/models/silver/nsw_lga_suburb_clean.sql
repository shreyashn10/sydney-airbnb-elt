{{ config(materialized='table', schema='silver') }}

select
  upper(trim(lga_name))     as lga_name,
  upper(trim(suburb_name))  as suburb_name,
  -- Use the same normalization logic as the code table
  upper(trim(regexp_replace(lga_name, '\s*\(.*?\)$', ''))) as lga_name_norm
from {{ source('bronze', 'nsw_lga_suburb_raw') }}