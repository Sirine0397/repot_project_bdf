with source as (
    select
        *,
        try_cast(source_airport_id as integer) as source_id,
        try_cast(destination_airport_id as integer) as destination_id
    from {{ source('bronze', 'routes') }}
),

airports as (
<<<<<<< HEAD
    select airport_id
    from {{ ref('stg_airports') }}
=======
    select airport_id from {{ ref('stg_airports') }}
>>>>>>> 1590beffe00e5d7bbe097c771d53103eae545908
),

checked as (
    select
        s.*,
        case
            when s.source_id is null then 'source airport id missing'
            when s.destination_id is null then 'destination airport id missing'
            when s.source_id not in (select airport_id from airports) then 'source airport unknown'
            when s.destination_id not in (select airport_id from airports) then 'destination airport unknown'
            when s.source_id = s.destination_id then 'same source and destination'
        end as rejection_reason
    from source as s
)

select *
from checked
where rejection_reason is not null
