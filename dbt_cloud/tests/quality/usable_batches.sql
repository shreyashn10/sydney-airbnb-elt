-- Block downstream publication if a replacement month has no usable rows.
select source_month as month_start
from {{ ref('listing_validation') }}
group by 1
having count(*) filter (where rejection_reason is null) = 0
