{{ config(materialized='view', schema='gold') }}

--Host-months (from the fact table)
with fact_months as (
  select distinct host_id, month_start
  from {{ ref('fact_listings_monthly') }}
  where host_id is not null
),

--Host snapshot versions and validity window (SCD2)
host_versions as (
  select
    h.host_id,
    nullif(trim(h.host_neighbourhood), '')          as host_neighbourhood,     -- may be null
    lower(trim(h.host_neighbourhood))               as host_neighbourhood_norm, -- may be null
    h.dbt_valid_from,
    coalesce(h.dbt_valid_to, 'infinity'::timestamp) as dbt_valid_to
  from {{ ref('host_snapshot') }} h
),

--Pick the snapshot row that was valid for that month
host_match as (
  select
    f.host_id,
    f.month_start,
    v.host_neighbourhood,
    v.host_neighbourhood_norm,
    v.dbt_valid_from,
    v.dbt_valid_to,
    row_number() over (
      partition by f.host_id, f.month_start
      order by v.dbt_valid_from desc
    ) as rn
  from fact_months f
  join host_versions v
    on v.host_id = f.host_id
   and v.dbt_valid_from <  (f.month_start + interval '1 month')   -- starts before month end
   and v.dbt_valid_to    >= (f.month_start)                       -- ends at/after month start
),

current_host as (
  select
    host_id,
    month_start,
    host_neighbourhood,
    host_neighbourhood_norm
  from host_match
  where rn = 1
),

--Map suburb with LGA 
mapped as (
  select
    c.host_id,
    c.month_start,
    c.host_neighbourhood,
    c.host_neighbourhood_norm,
    b.lga_code_2016
  from current_host c
  left join {{ ref('lga_suburb_bridge') }} b
    on c.host_neighbourhood_norm = lower(trim(b.suburb_name))
)

--if suburb is missing, label as 'Unknown' (no inference)
select
  host_id,
  month_start,
  coalesce(host_neighbourhood, 'Unknown') as host_neighbourhood_resolved,
  lga_code_2016                           as host_lga_code_2016,
  case when host_neighbourhood is not null then 'host_snapshot'
       else 'unknown' end                 as resolution_source
from mapped