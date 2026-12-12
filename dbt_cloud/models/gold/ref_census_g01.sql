{{ config(materialized='table', schema='gold') }}

-- Gold reference G01 (demographics)
select *
from {{ ref('census_g01_clean') }}
where lga_code_2016 is not null