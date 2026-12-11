with per_airport as (
    select
        source_airport_id as airport_id,
        count(distinct destination_airport_id) as distinct_destinations,
        count(*) as outgoing_routes,
        count(distinct airline_id) as distinct_airlines,
        round(
            100.0 * count_if(is_international) / count(*),
            1
        ) as international_share_pct
    from {{ ref('fact_routes') }}
    group by source_airport_id
)

select
    rank() over (
        order by p.distinct_destinations desc
    ) as connectivity_rank,
    a.airport_id,
    a.iata_code,
    a.airport_name,
    a.city,
    a.country,
    p.distinct_destinations,
    p.outgoing_routes,
    p.distinct_airlines,
    p.international_share_pct
from per_airport as p
join {{ ref('stg_airports') }} as a
    on a.airport_id = p.airport_id
order by connectivity_rank, a.airport_id
