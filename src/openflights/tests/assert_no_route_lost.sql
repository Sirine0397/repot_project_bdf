-- Every raw route is either in silver or in quarantine:
-- the test fails if this query returns rows.

with counts as (
    select
        (select count(*) from {{ source('bronze', 'routes') }}) as raw_routes,
        (select count(*) from {{ ref('stg_routes') }}) as silver_routes,
        (select count(*) from {{ ref('stg_routes_quarantine') }}) as quarantined_routes
)

select *
from counts
where raw_routes <> silver_routes + quarantined_routes
