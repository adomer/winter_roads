-- Type 2 history: a new row each time Caltrans changes a point's details.
-- Built from the snapshots, so replaying old days gives the same answer.
with observations as (
    select
        *,
        hash(
            district, county, route, direction, location_name,
            nearby_place, postmile, elevation_ft, latitude, longitude
        ) as details_hash
    from {{ ref('stg_chain_controls') }}
)

, changes as (
    select *
    from observations
    qualify details_hash is distinct from
        lag(details_hash) over (partition by point_id order by observed_at)
)

select
    md5(point_id || '|' || cast(epoch_us(observed_at) as varchar))              as point_version_id,
    point_id,
    district,
    county,
    route,
    direction,
    location_name,
    nearby_place,
    postmile,
    elevation_ft,
    latitude,
    longitude,
    observed_at                                                                 as valid_from,
    lead(observed_at) over (partition by point_id order by observed_at)         as valid_to,
    lead(observed_at) over (partition by point_id order by observed_at) is null as is_current
from changes
