-- The worst current status at each pass, plus snow on the way. Feeds the website.
with current_points as (
    select
        pass_points.pass_id,
        episodes.*,
        points.location_name,
        points.direction
    from {{ ref('int_pass_points') }} as pass_points
    inner join {{ ref('fct_chain_control_episodes') }} as episodes
        on pass_points.point_id = episodes.point_id and episodes.is_current
    inner join {{ ref('dim_chain_control_points') }} as points
        on pass_points.point_id = points.point_id and points.is_current
)

, worst as (
    select *
    from current_points
    qualify row_number() over (
        partition by pass_id order by severity desc, started_at, point_id
    ) = 1
)

, latest_forecast as (
    select *
    from {{ ref('stg_weather') }}
    qualify dense_rank() over (partition by pass_id order by issued_at desc, dt desc) = 1
)

, snow as (
    select
        latest_forecast.pass_id,
        any_value(latest_forecast.issued_at)                    as forecast_issued_at,
        round(sum(coalesce(latest_forecast.snowfall_in, 0)), 1) as snow_next_24h_in
    from latest_forecast
    inner join worst using (pass_id)
    where latest_forecast.valid_hour >= date_trunc('hour', worst.last_observed_at)
        and latest_forecast.valid_hour
            < date_trunc('hour', worst.last_observed_at) + interval '24 hours'
    group by latest_forecast.pass_id
)

select
    passes.pass_id,
    passes.pass_name,
    passes.route,
    worst.status,
    worst.category,
    statuses.meaning,
    worst.location_name,
    worst.direction,
    -- Caltrans's own change time still holds when our collection had a gap.
    coalesce(worst.reported_change_at, worst.started_at) as since,
    worst.last_observed_at                               as observed_at,
    snow.snow_next_24h_in,
    snow.forecast_issued_at
from {{ ref('passes') }} as passes
inner join worst using (pass_id)
left join {{ ref('chain_statuses') }} as statuses on worst.status = statuses.status
left join snow using (pass_id)
