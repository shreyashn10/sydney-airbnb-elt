{{ config(materialized='table', schema='gold') }}

with src as (
  select
    lga_code_2016,
    lga_name
  from {{ ref('nsw_lga_code_clean') }}
  where lga_code_2016 is not null
),

dedup as (
  select distinct
    lga_code_2016,
    lga_name
  from src
)

select
  lga_code_2016,
  lga_name
from dedup