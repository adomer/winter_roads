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

, point_days as (
    select
        pass_points.pass_id,
        observations.point_id,
        {{ pacific_date('observations.observed_at') }}               as observed_date,
        bool_or(statuses.category in ('chains', 'held', 'closed'))   as had_controls,
        count(distinct date_trunc('hour', observations.observed_at)) as hours_observed
    from {{ ref('stg_chain_controls') }} as observations
    inner join {{ ref('int_pass_points') }} as pass_points using (point_id)
    inner join {{ ref('chain_statuses') }} as statuses using (status)
    -- A sign that reports nothing is not evidence of a quiet day.
    where statuses.category <> 'unknown'
    group by all
    -- A sign that began the day with controls has them from an earlier storm, or is a
    -- closed seasonal gate. Neither says anything about this day's forecast.
    having not arg_min(statuses.category in ('chains', 'held', 'closed'), observations.observed_at)
)

, actual as (
    select
        pass_id,
        observed_date,
        bool_or(had_controls) as had_controls,
        max(hours_observed)   as hours_observed
    from point_days
    group by all
)

select
    actual.pass_id,
    actual.observed_date                                as report_date,
    day_ahead.issued_at                                 as forecast_issued_at,
    round(day_ahead.snow_in, 1)                         as forecast_snow_in,
    day_ahead.snow_in >= {{ var('snow_threshold_in') }} as forecast_controls,
    actual.had_controls,
    actual.hours_observed,
    case
        when forecast_controls and had_controls then 'hit'
        when forecast_controls then 'false alarm'
        when had_controls then 'miss'
        else 'correct quiet day'
    end                                                 as outcome
from actual
inner join day_ahead
    on actual.pass_id = day_ahead.pass_id
    and actual.observed_date = day_ahead.forecast_date
-- Leave out days we did not watch closely enough, including today.
where actual.hours_observed >= 22
