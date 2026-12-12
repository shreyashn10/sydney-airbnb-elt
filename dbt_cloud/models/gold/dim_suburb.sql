{{ config(materialized='table', schema='gold') }}

-- Source: Silver bridge that resolves LGA ↔ suburb
with src as (
  select
    lga_code_2016,
    suburb_name
  from {{ ref('lga_suburb_bridge') }}
  where lga_code_2016 is not null
),

-- Deduplicate in case the bridge has repeats
dedup as (
  select distinct
    suburb_name,
    lga_code_2016
  from src
)

select
  suburb_name,
  lga_code_2016
from dedup