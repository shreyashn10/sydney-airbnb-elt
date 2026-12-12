{{ config(materialized='table', schema='silver') }}

select
    -- Remove 'LGA' prefix and cast to integer
    replace(upper(lga_code_2016), 'LGA', '')::int as lga_code_2016,

    -- Basic population counts
    nullif(tot_p_m, '')::int as tot_male,
    nullif(tot_p_f, '')::int as tot_female,
    nullif(tot_p_p, '')::int as tot_population,

    -- Indigenous population totals
    nullif(indigenous_p_tot_m, '')::int as indigenous_p_tot_male,
    nullif(indigenous_p_tot_f, '')::int as indigenous_p_tot_female,
    nullif(indigenous_p_tot_p, '')::int as indigenous_p_tot_population,

    -- Language spoken at home
    nullif(lang_spoken_home_eng_only_p, '')::int as eng_only_tot_population,
    nullif(lang_spoken_home_oth_lang_p, '')::int as oth_lang_tot_population,

    -- Citizenship
    nullif(australian_citizen_m, '')::int as australian_citizen_male,
    nullif(australian_citizen_f, '')::int as australian_citizen_female,
    nullif(australian_citizen_p, '')::int as australian_citizen_p,

    -- Highest year of schooling completed
    nullif(high_yr_schl_comp_yr_12_eq_p, '')::int as comp_yr_12,
    nullif(high_yr_schl_comp_yr_10_eq_p, '')::int as comp_yr_10

from {{ source('bronze', 'census_g01_raw') }}