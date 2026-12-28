-- The worst current status at each pass, plus snow on the way. Feeds pass_report.json.
with current_points as (
    select
        episodes.*,
        points.location_name,
        points.direction,
        -- Caltrans's own change time still holds when our collection had a gap.
        coalesce(episodes.reported_change_at, episodes.started_at) as since
    from {{ ref('fct_chain_control_episodes') }} as episodes
    inner join {{ ref('dim_chain_control_points') }} as points using (point_id)
    where episodes.is_current and points.is_current
    -- Leave out a sign that has dropped out of its feed. Each district is one feed.
    qualify episodes.last_observed_at
        >= max(episodes.last_observed_at) over (partition by points.district)
        - interval '{{ var("gap_minutes") }} minutes'
)

, pass_signs as (
    select
        pass_points.pass_id,
        current_points.*,
        max(current_points.since) over (partition by pass_points.pass_id) as last_change_at
    from {{ ref('int_pass_points') }} as pass_points
    inner join current_points using (point_id)
)

, worst as (
    select *
    from pass_signs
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
    -- A pass is open only once the last of its signs is.
    case when worst.category = 'open' then worst.last_change_at else worst.since end as since,
    worst.last_observed_at                                                           as observed_at,
    snow.snow_next_24h_in,
    snow.forecast_issued_at
from {{ ref('passes') }} as passes
inner join worst using (pass_id)
left join {{ ref('chain_statuses') }} as statuses on worst.status = statuses.status
left join snow using (pass_id)
