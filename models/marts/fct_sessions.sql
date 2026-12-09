{{ config(
    materialized='dynamic_table' if target.type == 'snowflake' else 'table',
    target_lag=var('target_lag'),
    snowflake_warehouse=var('dt_warehouse'),
) }}

{%- set steps = var('funnel_steps') %}

with step_times as (
    select
        session_id,
        user_id,
        min(event_ts) as session_start,
        max(event_ts) as session_end,
        count(*) as events,
        sum(case when event_name = 'app_switch' then 1 else 0 end) as app_switches,
        sum(case when event_name = 'feature_search' then 1 else 0 end) as feature_searches
        {%- for step in steps %},
        min(case when event_name = '{{ step }}' then event_ts end) as {{ step }}_at
        {%- endfor %}
    from {{ ref('int_sessionized_events') }}
    group by session_id, user_id
)

select
    session_id,
    user_id,
    session_start,
    session_end,
    cast(session_start as date) as session_date,
    {{ dbt.datediff('session_start', 'session_end', 'second') }} as duration_seconds,
    events,
    app_switches,
    feature_searches,
    {%- for step in steps %}
    {{ step }}_at,
    {%- if loop.first %}
    {{ step }}_at is not null as reached_{{ step }}
    {%- else %}
    {#- ordered funnel: each step must happen after every previous step -#}
    {{ step }}_at is not null
        {%- for prev in steps[:loop.index0] %} and {{ prev }}_at is not null and {{ step }}_at >= {{ prev }}_at{% endfor %}
        as reached_{{ step }}
    {%- endif %}{{ "," if not loop.last }}
    {%- endfor %}
from step_times
