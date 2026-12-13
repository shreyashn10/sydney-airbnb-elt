select place from {{ ref('geo_lookup') }}
group by place having count(*) <> 1
union all
select place from {{ ref('geo_lookup') }}
where (status = 'resolved') <> (lga_code_2016 is not null)
union all
select cast(f.listing_sk as text)
from {{ ref('listing_month_with_host') }} f
left join {{ ref('dim_lga') }} d on d.lga_code_2016 = f.host_lga_code
group by f.listing_sk having count(*) <> 1
union all
select place from {{ ref('listing_geo_lookup') }}
group by place having count(*) <> 1
union all
select place from {{ ref('listing_geo_lookup') }}
where (status = 'resolved') <> (lga_code_2016 is not null)
