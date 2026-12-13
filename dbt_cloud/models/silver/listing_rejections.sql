{{ config(materialized='view') }}

-- Keep the source identifiers for reconciliation without replicating host names.
select source_file, source_month, listing_id, host_id, scrape_id, scraped_date, ingested_at, rejection_reason
from {{ ref('listing_validation') }}
where rejection_reason is not null
