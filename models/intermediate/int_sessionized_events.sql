{{ config(
    materialized='dynamic_table' if target.type == 'snowflake' else 'table',
    target_lag='downstream',
    snowflake_warehouse=var('dt_warehouse'),
) }}

-- A new session starts after more than session_timeout_minutes of inactivity.
-- Ordered by event time, not arrival time, so late events land in the right session.
with ordered as (
    select
        *,
        lag(event_ts) over (partition by user_id order by event_ts, event_id) as previous_event_ts
    from {{ ref('stg_events') }}
),

flagged as (
    select
        *,
        case
            when previous_event_ts is null then 1
            when {{ dbt.datediff('previous_event_ts', 'event_ts', 'second') }}
                > {{ var('session_timeout_minutes') * 60 }} then 1
            else 0
        end as is_session_start
    from ordered
),

numbered as (
    select
        *,
        sum(is_session_start) over (
            partition by user_id order by event_ts, event_id rows between unbounded preceding and current row
        ) as session_number
    from flagged
)

select
    *,
    user_id || '-' || cast(session_number as varchar) as session_id,
    lead(event_name) over (partition by user_id order by event_ts, event_id) as next_event_name,
    lead(event_ts) over (partition by user_id order by event_ts, event_id) as next_event_ts
from numbered
