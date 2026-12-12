{{ config(severity='warn') }}
select rejection_reason, count(*) as rejected_rows
from {{ ref('listing_rejections') }}
group by rejection_reason
