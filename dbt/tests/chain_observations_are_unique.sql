select point_id, observed_at
from {{ ref('stg_chain_controls') }}
group by all
having count(*) > 1
