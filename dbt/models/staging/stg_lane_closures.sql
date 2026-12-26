-- One row per closure per day: the last thing Caltrans said about it that day.
select
    * exclude (raw_key),
    min(observed_at) over (partition by dt, closure_key) as first_observed_at
from {{ source('lake', 'lane_closures') }}
{{ daily_filter() }}
qualify row_number() over (partition by dt, closure_key order by observed_at desc, raw_key) = 1
