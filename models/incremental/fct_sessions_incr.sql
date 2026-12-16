{{ config(
    materialized='incremental',
    incremental_strategy='append',
    pre_hook="{% if is_incremental() %}delete from {{ this }} where session_date >= {{ incremental_rebuild_from_date() }}{% endif %}",
    on_schema_change='fail',
    enabled=var('enable_incremental_path', false),
) }}

-- Incremental fct_sessions: rebuild every session_date from the first one the latest sessionization run
-- touched. Delete-then-append (not merge) so sessions that a late event merged into an earlier one
-- disappear instead of lingering.

{% if is_incremental() %}
{% set events %}(
    select *
    from {{ ref('int_sessionized_events_incr') }}
    where cast(session_start as date) >= {{ incremental_rebuild_from_date() }}
){% endset %}
{% else %}
{% set events = ref('int_sessionized_events_incr') %}
{% endif %}

select
    *,
    cast('{{ run_started_at.strftime("%Y-%m-%d %H:%M:%S.%f") }}' as timestamp) as built_at
from (
    {{ sessions_select(events) }}
) as sessions
