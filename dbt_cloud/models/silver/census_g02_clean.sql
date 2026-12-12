{{ config(materialized='table', schema='silver') }}

select
    -- Make key numeric (strip 'LGA' and cast)
    replace(upper(lga_code_2016), 'LGA', '')::int as lga_code_2016,
    nullif(median_age_persons, '')::int as median_age_persons,
    nullif(median_mortgage_repay_monthly, '')::int   as median_mortgage_repay_monthly,
    nullif(median_tot_prsnl_inc_weekly, '')::int     as median_personal_income_weekly,
    nullif(median_rent_weekly, '')::int              as median_rent_weekly,
    nullif(median_tot_fam_inc_weekly, '')::int       as median_family_income_weekly,
    nullif(average_num_psns_per_bedroom, '')::numeric(4,2)      as average_num_psns_per_bedroom,
    nullif(median_tot_hhd_inc_weekly, '')::int       as median_household_income_weekly,
    nullif(average_household_size, '')::numeric(4,2)        as avg_household_size

from {{ source('bronze', 'census_g02_raw') }}