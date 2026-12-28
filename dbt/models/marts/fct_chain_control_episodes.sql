-- One row per unbroken stretch of the same status at a point.
with observations as (
    select
        point_id,
        observed_at,
        status,
        status_changed_at,
        lag(observed_at) over (partition by point_id order by observed_at)  as previous_at,
        lag(published_at) over (partition by point_id order by observed_at) as previous_published_at,
        lag(status) over (partition by point_id order by observed_at)       as previous_status
    from {{ ref('stg_chain_controls') }}
)

, flagged as (
    select
        *,
        coalesce(
            observed_at - previous_at > interval '{{ var("gap_minutes") }} minutes', false
        ) as follows_gap
    from observations
)

, numbered as (
    select
        *,
        -- Start again after a gap too: we cannot say what happened in between.
        sum(case when follows_gap or status is distinct from previous_status then 1 else 0 end)
            over (partition by point_id order by observed_at rows unbounded preceding) as episode
    from flagged
)

, episodes as (
    select
        point_id,
        episode,
        any_value(status)                                as status,
        min(observed_at)                                 as first_observed_at,
        max(observed_at)                                 as last_observed_at,
        arg_min(status_changed_at, observed_at)          as reported_change_at,
        -- arg_min would skip the null that marks a point's very first snapshot.
        arg_min_null(previous_published_at, observed_at) as previous_published_at,
        arg_min(follows_gap, observed_at)                as starts_after_gap,
        arg_min_null(previous_at, observed_at)           as previous_at,
        count(*)                                         as observations
    from numbered
    group by point_id, episode
)

, dated as (
    select
        *,
        -- Caltrans reports when the status changed, which beats our polling time,
        -- provided it is later than the last file that still showed the old status.
        -- After a gap, the old status lasted at least until our last sighting of it.
        case
            when reported_change_at <= first_observed_at
                and (previous_published_at is null or reported_change_at > previous_published_at)
                then greatest(reported_change_at, case when starts_after_gap then previous_at end)
            else first_observed_at
        end as own_start_at
    from episodes
)

, started as (
    select
        *,
        -- One wrong change time must not put an episode before the one it follows.
        max(own_start_at) over (
            partition by point_id order by episode rows unbounded preceding
        ) as started_at
    from dated
)

, ended as (
    select
        *,
        lead(started_at) over (partition by point_id order by episode)       as next_started_at,
        lead(starts_after_gap) over (partition by point_id order by episode) as ends_in_gap
    from started
)

select
    md5(point_id || '|' || cast(epoch_us(first_observed_at) as varchar)) as episode_id,
    point_id,
    status,
    coalesce(statuses.category, 'unknown')                               as category,
    coalesce(statuses.severity, 0)                                       as severity,
    started_at,
    -- Before a gap, the last sighting is all we can vouch for.
    case when ends_in_gap then last_observed_at else next_started_at end as ended_at,
    next_started_at is null                                              as is_current,
    starts_after_gap,
    coalesce(ends_in_gap, false)                                         as ends_in_gap,
    reported_change_at,
    first_observed_at,
    last_observed_at,
    observations,
    date_diff(
        'minute',
        started_at,
        case when ends_in_gap then last_observed_at else coalesce(next_started_at, last_observed_at) end
    )                                                                    as duration_minutes
from ended
left join {{ ref('chain_statuses') }} as statuses using (status)
