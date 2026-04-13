-- models/staging/stg_flights.sql
-- Staging model: clean and standardize raw flight routes

with source as (
    select * from {{ source('flights_raw', 'raw_flights') }}
),

cleaned as (
    select
        upper(trim(airline))         as airline_code,
        upper(trim(source_airport))  as origin_iata,
        upper(trim(dest_airport))    as destination_iata,
        cast(stops as integer)       as num_stops,
        case when stops = 0 then true else false end as is_direct_flight,
        equipment                    as aircraft_type,
        batch_date,
        ingestion_timestamp

    from source
    where
        airline is not null
        and source_airport is not null
        and dest_airport is not null
        and length(trim(source_airport)) = 3
        and length(trim(dest_airport)) = 3
)

select * from cleaned
