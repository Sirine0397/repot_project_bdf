-- The connectivity table accounts for every route of the fact table exactly once.

with fact as (
    select count(*) as routes
    from {{ ref('fact_routes') }}
),

gold as (
    select sum(outgoing_routes) as routes
    from {{ ref('gold_airport_connectivity') }}
)

select *
from fact, gold
where fact.routes <> gold.routes
