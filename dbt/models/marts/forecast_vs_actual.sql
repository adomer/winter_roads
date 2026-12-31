-- Did the forecast issued before midnight predict new chain controls the next day?
with forecasts as (
    select
        pass_id,
        issued_at,
        valid_hour,
        snowfall_in,
        {{ pacific_date('valid_hour') }} as forecast_date
    from {{ ref('stg_weather') }}
    qualify row_number() over (partition by pass_id, issued_at, valid_hour order by dt) = 1
)

, day_ahead as (
    select
        pass_id,
        forecast_date,
        issued_at,
        sum(coalesce(snowfall_in, 0)) as snow_in
    from forecasts
    -- Only the day before counts, so an old forecast cannot stand in for a missing one.
    where {{ pacific_date('issued_at') }} = forecast_date - 1
    group by pass_id, forecast_date, issued_at
    -- 23 allows for the day the clocks go forward.
    having count(*) >= 23
    qualify row_number() over (partition by pass_id, forecast_date order by issued_at desc) = 1
)

, readings as (
    select
        pass_points.pass_id,
        observations.point_id,
        observations.observed_at,
        {{ pacific_date('observations.observed_at') }}      as observed_date,
        statuses.category in ('chains', 'held')             as has_chains,
        statuses.category in ('chains', 'held', 'closed')   as has_controls,
        lag(statuses.category in ('chains', 'held', 'closed')) over (
            partition by observations.point_id order by observations.observed_at
        )                                                   as had_controls_before
    from {{ ref('stg_chain_controls') }} as observations
    inner join {{ ref('int_pass_points') }} as pass_points using (point_id)
    inner join {{ ref('chain_statuses') }} as statuses using (status)
    -- A sign that reports nothing is not evidence of a quiet day.
    where statuses.category <> 'unknown'
)

, point_days as (
    select
        pass_id,
        point_id,
        observed_date,
        arg_min(has_chains, observed_at)                  as began_with_chains,
        arg_min(has_controls, observed_at)                as began_with_controls,
        bool_or(has_controls and not had_controls_before) as controls_went_up,
        count(distinct date_trunc('hour', observed_at))   as hours_observed
    from readings
    group by all
)

, actual as (
    select
        pass_id,
        observed_date,
        coalesce(bool_or(controls_went_up), false) as controls_went_up,
        max(hours_observed)                        as hours_observed
    from point_days
    group by all
    -- When chains are already up, or every sign is closed, no new controls says nothing
    -- about the forecast. One closed sign is often a seasonal gate, so it is ignored.
    having bool_or(controls_went_up)
        or not (bool_or(began_with_chains) or bool_and(began_with_controls))
)

select
    actual.pass_id,
    actual.observed_date                                as report_date,
    day_ahead.issued_at                                 as forecast_issued_at,
    round(day_ahead.snow_in, 1)                         as forecast_snow_in,
    day_ahead.snow_in >= {{ var('snow_threshold_in') }} as forecast_controls,
    actual.controls_went_up,
    actual.hours_observed,
    case
        when forecast_controls and controls_went_up then 'hit'
        when forecast_controls then 'false alarm'
        when controls_went_up then 'miss'
        else 'correct quiet day'
    end                                                 as outcome
from actual
inner join day_ahead
    on actual.pass_id = day_ahead.pass_id
    and actual.observed_date = day_ahead.forecast_date
-- Leave out days we did not watch closely enough, and the newest day, which is not over yet.
where actual.hours_observed >= 22
    and actual.observed_date < (select max(observed_date) from readings)
