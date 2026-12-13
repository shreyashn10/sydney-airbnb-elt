-- A name can identify both a council and a suburb. Resolve only unanimous codes.
with candidates as (
  select lower(trim(lga_name)) as place, lga_code_2016 from {{ ref('dim_lga') }}
  union
  select lower(trim(lga_name_norm)), lga_code_2016 from {{ ref('nsw_lga_code_clean') }}
  union
  select lower(trim(suburb_name)), lga_code_2016 from {{ ref('dim_suburb') }}
)
select place,
       case when count(distinct lga_code_2016) = 1 then min(lga_code_2016) end as lga_code_2016,
       case when count(distinct lga_code_2016) = 1 then 'resolved' else 'ambiguous' end as status
from candidates
where place <> '' and lga_code_2016 is not null
group by place
