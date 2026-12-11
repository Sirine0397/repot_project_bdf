-- Codeshare routes are excluded: they are operated by another airline.

with per_airline_airport as (
    select
        airline_id,
        source_airport_id,
        count(*) as routes_from_airport
    from {{ ref('fact_routes') }}
    where airline_id is not null
      and not is_codeshare
    group by airline_id, source_airport_id
),

per_airline as (
    select
        airline_id,
        sum(routes_from_airport) as total_routes,
        arg_max(source_airport_id, routes_from_airport) as hub_airport_id,
        max(routes_from_airport) as hub_routes
    from per_airline_airport
    group by airline_id
)

select
    al.airline_name,
    al.iata_code as airline_iata,
    al.country as airline_country,
    p.total_routes,
    ap.iata_code as hub_iata,
    ap.city as hub_city,
    p.hub_routes,
    round(100.0 * p.hub_routes / p.total_routes, 1) as hub_share_pct
from per_airline as p
join {{ ref('stg_airlines') }} as al
    on al.airline_id = p.airline_id
join {{ ref('stg_airports') }} as ap
    on ap.airport_id = p.hub_airport_id
where p.total_routes >= 50
order by p.total_routes desc
