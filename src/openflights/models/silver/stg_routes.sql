with source as (
    select * from {{ source('bronze', 'routes') }}
),

typed as (
    select
<<<<<<< HEAD
        row_number() over (
            order by airline, source_airport_id,
                     destination_airport_id, equipment
        ) as route_id,
=======
        row_number() over (order by airline, source_airport_id, destination_airport_id, equipment) as route_id,
>>>>>>> 1590beffe00e5d7bbe097c771d53103eae545908
        upper(trim(airline)) as airline_code,
        try_cast(airline_id as integer) as airline_id,
        upper(trim(source_airport)) as source_airport_code,
        try_cast(source_airport_id as integer) as source_airport_id,
        upper(trim(destination_airport)) as destination_airport_code,
        try_cast(destination_airport_id as integer) as destination_airport_id,
        coalesce(upper(trim(codeshare)) = 'Y', false) as is_codeshare,
        try_cast(stops as integer) as stops,
        nullif(trim(equipment), '') as equipment
    from source
)

select r.*
from typed as r
<<<<<<< HEAD
join {{ ref('stg_airports') }} as src
    on src.airport_id = r.source_airport_id
join {{ ref('stg_airports') }} as dst
    on dst.airport_id = r.destination_airport_id
=======
join {{ ref('stg_airports') }} as src on src.airport_id = r.source_airport_id
join {{ ref('stg_airports') }} as dst on dst.airport_id = r.destination_airport_id
>>>>>>> 1590beffe00e5d7bbe097c771d53103eae545908
where r.source_airport_id <> r.destination_airport_id
