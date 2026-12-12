{{ config(materialized='table', schema='gold') }}

with src as (
  select
    host_id,
    host_name,
    host_since,
    host_is_superhost,
    dbt_valid_from              -- snapshot version start
  from {{ ref('host_snapshot') }}
  where dbt_valid_to is null        -- only the current version per host
    and host_id is not null
    and host_name is not null
    and host_since is not null
),

-- pick the most recent by snapshot version start.
ranked as (
  select
    host_id,
    host_name,
    host_since,
    host_is_superhost,
    row_number() over (
      partition by host_id
      order by dbt_valid_from desc
    ) as rn
  from src
)

select
  host_id,
  host_name,
  host_since,
  host_is_superhost
from ranked
where rn = 1