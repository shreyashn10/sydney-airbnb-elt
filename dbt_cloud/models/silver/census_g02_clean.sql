{{ config(materialized='table', schema='silver') }}

select
    -- Make key numeric (strip 'LGA' and cast)
    {{ safe_number("regexp_replace(upper(trim(lga_code_2016)), '^LGA', '')") }} as lga_code_2016,
    {{ safe_number('median_age_persons') }} as median_age_persons,
    {{ safe_number('median_mortgage_repay_monthly') }}   as median_mortgage_repay_monthly,
    {{ safe_number('median_tot_prsnl_inc_weekly') }}     as median_personal_income_weekly,
    {{ safe_number('median_rent_weekly') }}              as median_rent_weekly,
    {{ safe_number('median_tot_fam_inc_weekly') }}       as median_family_income_weekly,
    {{ safe_number('average_num_psns_per_bedroom', 'numeric(4,2)', '99.99') }}      as average_num_psns_per_bedroom,
    {{ safe_number('median_tot_hhd_inc_weekly') }}       as median_household_income_weekly,
    {{ safe_number('average_household_size', 'numeric(4,2)', '99.99') }}        as avg_household_size

from {{ source('bronze', 'census_g02_raw') }}
