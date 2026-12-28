-- One row per closure, with its final known state.
with latest as (
    select *
    from {{ ref('stg_lane_closures') }}
    qualify row_number() over (partition by closure_key order by dt desc) = 1
)

, first_seen as (
    select closure_key, min(first_observed_at) as first_observed_at
    from {{ ref('stg_lane_closures') }}
    group by closure_key
)

, distances as (
    select
        latest.closure_key,
        passes.pass_id,
        passes.radius_km,
        -- Measured from whichever end of the closure is nearer to the pass.
        least(
            {{ dbt_utils.haversine_distance(
                'latest.latitude', 'latest.longitude',
                'passes.latitude', 'passes.longitude', unit='km'
            ) }},
            {{ dbt_utils.haversine_distance(
                'latest.end_latitude', 'latest.end_longitude',
                'passes.latitude', 'passes.longitude', unit='km'
            ) }}
        ) as distance_km
    from latest
    inner join {{ ref('passes') }} as passes on latest.route = passes.route
)

, nearest_pass as (
    select closure_key, pass_id
    from distances
    where distance_km <= radius_km
    qualify row_number() over (partition by closure_key order by distance_km, pass_id) = 1
)

select
    latest.* exclude (dt, first_observed_at, observed_at),
    -- Null when the closure is not near a pass.
    nearest_pass.pass_id,
    first_seen.first_observed_at,
    latest.observed_at                                   as last_observed_at,
    case
        when cancelled_at is not null then 'cancelled'
        when cleared_at is not null then 'finished'
        when in_place_at is not null then 'in place'
        else 'scheduled'
    end                                                  as state,
    closure_type = 'Full'                                as is_full_closure,
    -- Caltrans also marks closed ramps and rest areas as full closures.
    closure_type = 'Full'
        and facility in ('Mainline', 'Conventional Hwy') as closes_road,
    -- Null until crews report that the closure is in place.
    date_diff('minute', scheduled_start_at, in_place_at) as start_delay_minutes
from latest
inner join first_seen using (closure_key)
left join nearest_pass using (closure_key)
