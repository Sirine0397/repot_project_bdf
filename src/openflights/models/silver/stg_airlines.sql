with source as (
    select * from {{ source('bronze', 'airlines') }}
),

typed as (
    select
        try_cast(airline_id as integer) as airline_id,
        trim(name) as airline_name,
        nullif(upper(trim(iata)), '') as iata_code,
        nullif(upper(trim(icao)), '') as icao_code,
        trim(country) as country,
        upper(trim(active)) = 'Y' as is_active
    from source
)

select *
from typed
where airline_id > 0
<<<<<<< HEAD
qualify row_number() over (
    partition by airline_id
    order by airline_name
) = 1
=======
qualify row_number() over (partition by airline_id order by airline_name) = 1
>>>>>>> 1590beffe00e5d7bbe097c771d53103eae545908
