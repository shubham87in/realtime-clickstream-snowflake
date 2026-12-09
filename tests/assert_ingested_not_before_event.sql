select event_id
from {{ ref('stg_events') }}
where ingested_at < event_ts
