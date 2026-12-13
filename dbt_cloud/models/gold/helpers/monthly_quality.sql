{{ config(materialized='view') }}

-- Retain every listing-month. Both revenue estimates use the same activity rule.
select month_start, host_geo_status,
       count(*) as listing_months,
       count(*) filter (where price_review_required and has_availability) as flagged_active,
       sum(case when has_availability then price * estimated_nights else 0 end) as revenue,
       sum(case when has_availability and not price_review_required
                then price * estimated_nights else 0 end) as revenue_excluding_flagged
from {{ ref('listing_month_with_host') }}
group by month_start, host_geo_status
