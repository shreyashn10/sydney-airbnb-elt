-- Block downstream publication if a replacement month has no usable rows.
select date_trunc('month', scraped_date::date) as month_start
from {{ ref('listing_validation') }}
group by 1
having count(*) filter (where rejection_reason is null) = 0
