select 'G01' as dataset, lga_code_2016 from {{ ref('census_g01_clean') }}
group by lga_code_2016 having lga_code_2016 is null or count(*) > 1
union all
select 'G02', lga_code_2016 from {{ ref('census_g02_clean') }}
group by lga_code_2016 having lga_code_2016 is null or count(*) > 1
