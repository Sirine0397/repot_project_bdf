with source as (
    select * from {{ source('bronze', 'airports') }}
),

typed as (
    select
        try_cast(airport_id as integer) as airport_id,
        trim(name) as airport_name,
        trim(city) as city,
        trim(country) as country,
        nullif(upper(trim(iata)), '') as iata_code,
        nullif(upper(trim(icao)), '') as icao_code,
        try_cast(latitude as double) as latitude,
        try_cast(longitude as double) as longitude,
        try_cast(altitude as integer) as altitude_ft,
        type as airport_type
    from source
)

select *
from typed
where airport_id is not null
  and latitude between -90 and 90
  and longitude between -180 and 180
-- Keep a single row per airport if the source delivers duplicates
<<<<<<< HEAD
qualify row_number() over (
    partition by airport_id
    order by airport_name
) = 1
=======
qualify row_number() over (partition by airport_id order by airport_name) = 1
>>>>>>> 1590beffe00e5d7bbe097c771d53103eae545908
