{{ config(
    materialized='incremental',
    incremental_strategy='append',
    pre_hook="{% if is_incremental() %}delete from {{ this }} where session_date >= {{ incremental_rebuild_from_date() }}{% endif %}",
    on_schema_change='fail',
    enabled=var('enable_incremental_path', false),
) }}

-- Incremental fct_funnel_daily: re-aggregates only the days fct_sessions_incr just rebuilt.
-- depends_on: {{ ref('int_sessionized_events_incr') }}

{% if is_incremental() %}
{% set sessions %}(
    select *
    from {{ ref('fct_sessions_incr') }}
    where session_date >= {{ incremental_rebuild_from_date() }}
){% endset %}
{% else %}
{% set sessions = ref('fct_sessions_incr') %}
{% endif %}

{{ funnel_daily_select(sessions) }}
