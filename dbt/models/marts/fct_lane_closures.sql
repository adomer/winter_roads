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

select
    latest.* exclude (dt, first_observed_at, observed_at),
    first_seen.first_observed_at,
    latest.observed_at                                   as last_observed_at,
    case
        when cancelled_at is not null then 'cancelled'
        when cleared_at is not null then 'finished'
        when in_place_at is not null then 'in place'
        else 'scheduled'
    end                                                  as state,
    closure_type = 'Full'                                as is_full_closure,
    -- Null until crews report that the closure is in place.
    date_diff('minute', scheduled_start_at, in_place_at) as start_delay_minutes
from latest
inner join first_seen using (closure_key)
