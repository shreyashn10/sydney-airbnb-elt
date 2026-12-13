select 'host' as entity, host_id as id from {{ ref('host_observations') }}
group by host_id, scraped_date having count(*) > 1
union all
select 'listing', listing_id from {{ ref('listing_observations') }}
group by listing_id, scraped_date having count(*) > 1
union all
select 'current host', host_id from {{ ref('host_snapshot') }}
where dbt_valid_to is null group by host_id having count(*) > 1
union all
select 'current listing', listing_id from {{ ref('listing_snapshot') }}
where dbt_valid_to is null group by listing_id having count(*) > 1
