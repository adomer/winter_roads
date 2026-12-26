select *
from {{ ref('fct_chain_control_episodes') }}
qualify coalesce(ended_at, last_observed_at)
    > lead(started_at) over (partition by point_id order by first_observed_at)
