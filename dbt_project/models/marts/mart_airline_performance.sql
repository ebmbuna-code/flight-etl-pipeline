-- models/marts/mart_airline_performance.sql
-- Mart: airline-level route performance metrics

with flights as (
    select * from {{ ref('stg_flights') }}
),

airline_stats as (
    select
        airline_code,
        count(*)                                        as total_routes,
        sum(case when is_direct_flight then 1 else 0 end) as direct_routes,
        count(distinct origin_iata)                     as unique_origins,
        count(distinct destination_iata)                as unique_destinations,
        count(distinct origin_iata || '-' || destination_iata) as unique_route_pairs,
        round(
            100.0 * sum(case when is_direct_flight then 1 else 0 end) / count(*), 2
        )                                               as direct_route_pct

    from flights
    group by airline_code
),

ranked as (
    select
        *,
        rank() over (order by total_routes desc) as rank_by_routes,
        rank() over (order by unique_destinations desc) as rank_by_destinations
    from airline_stats
)

select * from ranked
order by total_routes desc
