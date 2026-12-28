-- Match each chain control point to the nearest pass on the same route.
-- Sonora Pass has a wider radius_km because its western winter gate is 32.6 km away.
with points as (
    select point_id, route, latitude, longitude
    from {{ ref('dim_chain_control_points') }}
    where is_current
)

, distances as (
    select
        points.point_id,
        passes.pass_id,
        passes.radius_km,
        -- Straight-line distance, not driving distance.
        {{ dbt_utils.haversine_distance(
            'points.latitude', 'points.longitude',
            'passes.latitude', 'passes.longitude', unit='km'
        ) }} as distance_km
    from points
    inner join {{ ref('passes') }} as passes on points.route = passes.route
)

select point_id, pass_id, distance_km
from distances
where distance_km <= radius_km
qualify row_number() over (partition by point_id order by distance_km, pass_id) = 1
