-- One row per valid route, linked to the airport and airline dimensions of silver.

select
    r.route_id,
    r.airline_id,
    r.source_airport_id,
    r.destination_airport_id,
    r.is_codeshare,
    r.stops,
    src.country <> dst.country as is_international,
    round(
        2 * 6371 * asin(sqrt(
            pow(sin(radians(dst.latitude - src.latitude) / 2), 2)
            + cos(radians(src.latitude)) * cos(radians(dst.latitude))
            * pow(sin(radians(dst.longitude - src.longitude) / 2), 2)
        )),
        0
    ) as distance_km
from {{ ref('stg_routes') }} as r
join {{ ref('stg_airports') }} as src
    on src.airport_id = r.source_airport_id
join {{ ref('stg_airports') }} as dst
    on dst.airport_id = r.destination_airport_id
