{{ config(materialized='table', schema='silver') }}

select
    -- Remove 'LGA' prefix and cast to integer
    {{ safe_number("regexp_replace(upper(trim(lga_code_2016)), '^LGA', '')") }} as lga_code_2016,

    -- Basic population counts
    {{ safe_number('tot_p_m') }} as tot_male,
    {{ safe_number('tot_p_f') }} as tot_female,
    {{ safe_number('tot_p_p') }} as tot_population,

    -- Indigenous population totals
    {{ safe_number('indigenous_p_tot_m') }} as indigenous_p_tot_male,
    {{ safe_number('indigenous_p_tot_f') }} as indigenous_p_tot_female,
    {{ safe_number('indigenous_p_tot_p') }} as indigenous_p_tot_population,

    -- Language spoken at home
    {{ safe_number('lang_spoken_home_eng_only_p') }} as eng_only_tot_population,
    {{ safe_number('lang_spoken_home_oth_lang_p') }} as oth_lang_tot_population,

    -- Citizenship
    {{ safe_number('australian_citizen_m') }} as australian_citizen_male,
    {{ safe_number('australian_citizen_f') }} as australian_citizen_female,
    {{ safe_number('australian_citizen_p') }} as australian_citizen_p,

    -- Highest year of schooling completed
    {{ safe_number('high_yr_schl_comp_yr_12_eq_p') }} as comp_yr_12,
    {{ safe_number('high_yr_schl_comp_yr_10_eq_p') }} as comp_yr_10

from {{ source('bronze', 'census_g01_raw') }}
