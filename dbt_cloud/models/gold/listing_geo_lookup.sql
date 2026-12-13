-- Listing neighbourhoods are council names in the Sydney extract.
-- Only fall back to the shared lookup when no unique exact council exists.
with councils as (
  select lower(trim(lga_name)) as place, min(lga_code_2016) as code
  from {{ ref('dim_lga') }}
  group by lower(trim(lga_name))
  having count(distinct lga_code_2016) = 1
)
select g.place, coalesce(c.code, g.lga_code_2016) as lga_code_2016,
       case when c.code is not null then 'resolved' else g.status end as status
from {{ ref('geo_lookup') }} g
left join councils c using (place)
