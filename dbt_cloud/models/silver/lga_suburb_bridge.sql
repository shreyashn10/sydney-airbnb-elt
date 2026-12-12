{{ config(materialized='table', schema='silver') }}

with lga as (
  select lga_code_2016, lga_name, lga_name_norm
  from {{ ref('nsw_lga_code_clean') }}
),
subs as (
  select lga_name, suburb_name, lga_name_norm
  from {{ ref('nsw_lga_suburb_clean') }}
)
select distinct
  l.lga_code_2016,
  l.lga_name,
  s.suburb_name
from lga l
join subs s
  on s.lga_name_norm = l.lga_name_norm