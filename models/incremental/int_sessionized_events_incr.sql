{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='event_id',
    on_schema_change='fail',
    enabled=var('enable_incremental_path', false),
) }}

-- Incremental variant of int_sessionized_events: same sessionization rule, but each run only
-- re-sessionizes the recent past instead of every event.
--
-- Window: everything with event_ts >= max(event_ts already loaded) - lookback, where the lookback is
-- sized from fct_event_lateness (see incremental_lookback_seconds). If a user's session straddles the
-- window start, their window is pulled back to that session's start so it is rebuilt whole.
-- A late event whose event_ts is older than the window is NOT picked up: that is
-- the price of not recomputing everything, and why the lookback has to cover observed lateness.
--
-- session_id is user_id + session start time (not a running number), so ids stay stable when only part
-- of a user's history is recomputed.
-- depends_on: {{ ref('fct_event_lateness') }}

with
{% if is_incremental() %}
bounds as (
    select coalesce(
        {{ dbt.dateadd('second', '-1 * ' ~ incremental_lookback_seconds(), 'max(event_ts)') }},
        cast('1900-01-01' as timestamp)
    ) as window_start
    from {{ this }}
),

-- Users whose last session before the window ended within one session timeout of it: that session
-- could continue into the window, so rebuild it from its start.
user_anchor as (
    select t.user_id, max(t.session_start) as reprocess_from
    from {{ this }} as t
    cross join bounds as b
    where t.event_ts < b.window_start
    group by t.user_id, b.window_start
    having max(t.event_ts) >= {{ dbt.dateadd('second', -1 * var('session_timeout_minutes') * 60, 'b.window_start') }}
),

events as (
    select s.*
    from {{ ref('stg_events') }} as s
    cross join bounds as b
    left join user_anchor as u on s.user_id = u.user_id
    where s.event_ts >= coalesce(u.reprocess_from, b.window_start)
),
{% else %}
events as (
    select * from {{ ref('stg_events') }}
),
{% endif %}

flagged as (
    select
        *,
        case
            when previous_event_ts is null then 1
            when {{ dbt.datediff('previous_event_ts', 'event_ts', 'second') }}
                > {{ var('session_timeout_minutes') * 60 }} then 1
            else 0
        end as is_session_start
    from (
        select
            *,
            lag(event_ts) over (partition by user_id order by event_ts, event_id) as previous_event_ts
        from events
    ) as ordered
),

anchored as (
    select
        *,
        max(case when is_session_start = 1 then event_ts end) over (
            partition by user_id order by event_ts, event_id rows between unbounded preceding and current row
        ) as session_start
    from flagged
)

select
    event_id,
    user_id,
    event_name,
    event_ts,
    ingested_at,
    event_date,
    app,
    from_app,
    to_app,
    search_query,
    session_start,
    user_id || '-' || cast(session_start as varchar) as session_id,
    cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as sessionized_at
from anchored
