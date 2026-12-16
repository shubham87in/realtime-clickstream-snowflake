-- At-least-once delivery means duplicates: keep the first delivery of each event_id.
with ranked as (
    select
        event_id,
        user_id,
        event_name,
        cast(event_ts as timestamp) as event_ts,
        cast(ingested_at as timestamp) as ingested_at,
        {{ json_str('payload', 'app') }} as app,
        {{ json_str('payload', 'from_app') }} as from_app,
        {{ json_str('payload', 'to_app') }} as to_app,
        {{ json_str('payload', 'query') }} as search_query,
        row_number() over (partition by event_id order by ingested_at) as delivery_number
    from {{ source('events', 'raw_events') if target.type == 'snowflake' and var('use_raw_table', false) else ref('raw_events') }}
)

select
    event_id,
    user_id,
    event_name,
    event_ts,
    ingested_at,
    cast(event_ts as date) as event_date,
    app,
    from_app,
    to_app,
    search_query
from ranked
where delivery_number = 1
{%- if var('ingested_before', none) is not none %}
  -- replay only: pretend the warehouse has received only what arrived before this instant
  and ingested_at < cast('{{ var("ingested_before") }}' as timestamp)
{%- endif %}
