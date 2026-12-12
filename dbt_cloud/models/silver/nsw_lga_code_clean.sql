{{ config(materialized='table', schema='silver') }}

with base as (
  select
    -- Some files store codes like "LGA10050", others just digits.
    case
      when lga_code ~ '^[0-9]+$' then lga_code::int
      else replace(upper(lga_code), 'LGA', '')::int
    end as lga_code_2016,
    upper(trim(lga_name)) as lga_name,
    -- Strip trailing parenthetical qualifiers, e.g. "XYZ (A)" -> "XYZ"
    upper(trim(regexp_replace(lga_name, '\s*\(.*?\)$', ''))) as lga_name_norm
  from {{ source('bronze', 'nsw_lga_code_raw') }}
)
select
  lga_code_2016,
  lga_name,
  lga_name_norm
from base