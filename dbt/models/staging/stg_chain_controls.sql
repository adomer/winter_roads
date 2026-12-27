select
    dt,
    point_id,
    observed_at,
    published_at,
    status_changed_at,
    in_service,
    status,
    district,
    county,
    route,
    direction,
    location_name,
    nearby_place,
    postmile,
    elevation_ft,
    latitude,
    longitude
from {{ source('lake', 'chain_controls') }}
{{ daily_filter() }}
qualify row_number() over (partition by point_id, observed_at order by raw_key) = 1
