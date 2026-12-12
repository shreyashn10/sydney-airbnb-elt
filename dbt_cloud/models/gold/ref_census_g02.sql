{{ config(materialized='table', schema='gold') }}

-- Gold reference G02 (economics & housing)
select *
from {{ ref('census_g02_clean') }}
where lga_code_2016 is not null