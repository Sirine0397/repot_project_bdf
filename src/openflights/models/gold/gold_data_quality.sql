with raw_airports as (
    select * from {{ source('bronze', 'airports') }}
),

raw_airlines as (
    select * from {{ source('bronze', 'airlines') }}
),

raw_routes as (
    select * from {{ source('bronze', 'routes') }}
)

select
    'airports' as dataset,
    'IATA code missing' as issue,
    count_if(iata is null or trim(iata) = '') as affected_rows,
    count(*) as total_rows
from raw_airports

union all

select
    'airports',
    'excluded from silver (invalid id or coordinates)',
    count(*) - (select count(*) from {{ ref('stg_airports') }}),
    count(*)
from raw_airports

union all

select
    'airlines',
    'inactive airline',
    count_if(upper(active) = 'N'),
    count(*)
from raw_airlines

union all

select
    'routes',
    'airline id missing',
    count_if(airline_id is null),
    count(*)
from raw_routes

union all

select
    'routes',
    'quarantined: ' || rejection_reason,
    count(*),
    (select count(*) from raw_routes)
from {{ ref('stg_routes_quarantine') }}
group by rejection_reason

union all

select
    'routes',
    'equipment missing',
    count_if(equipment is null or trim(equipment) = ''),
    count(*)
from raw_routes
