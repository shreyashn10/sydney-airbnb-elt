{% snapshot host_snapshot %}
{{ config(target_schema='snapshots', unique_key='host_id',
          strategy='timestamp', updated_at='scraped_ts') }}

-- Snapshot the latest known state only. Absence from a monthly file is not a deletion.
select o.*, o.scraped_date::timestamp as scraped_ts,
       date_trunc('month', o.scraped_date)::date as month_start
from (
  select host_id, max(scraped_date) as scraped_date
  from {{ ref('host_observations') }}
  group by host_id
) latest
join {{ ref('host_observations') }} o using (host_id, scraped_date)
{% endsnapshot %}
