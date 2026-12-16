{#- Session and funnel logic shared by the dynamic-table path and the incremental path,
    so the two can only differ in how much data they recompute, never in what they compute. -#}

{% macro sessions_select(events_relation) %}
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
    from {{ events_relation }}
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
{% endmacro %}


{% macro funnel_daily_select(sessions_relation) %}
{%- set steps = var('funnel_steps') %}
select
    session_date,
    count(*) as sessions
    {%- for step in steps %},
    sum(case when reached_{{ step }} then 1 else 0 end) as {{ step }}_sessions
    {%- endfor %}
    {%- for step in steps[1:] %},
    cast(sum(case when reached_{{ step }} then 1 else 0 end) as {{ dbt.type_float() }})
        / nullif(sum(case when reached_{{ steps[loop.index0] }} then 1 else 0 end), 0) as {{ step }}_step_conversion
    {%- endfor %}
from {{ sessions_relation }}
group by session_date
{% endmacro %}


{#- How far back each incremental run re-sessionizes, in seconds, as a SQL expression.
    Sized from observed lateness in fct_event_lateness unless an explicit value is set:
      incremental_lookback_seconds: <int>   fixed window (overrides the policy)
      incremental_lookback_policy: max      worst lateness ever observed (no late event is dropped
                                            unless it is later than anything seen before)
      incremental_lookback_policy: p99      worst daily p99 lateness (cheaper; drops the tail) -#}
{% macro incremental_lookback_seconds() %}
    {%- set fixed = var('incremental_lookback_seconds', none) -%}
    {%- set policy = var('incremental_lookback_policy', 'max') -%}
    {%- if fixed is not none -%}
        {{ fixed | int }}
    {%- elif policy == 'p99' -%}
        (select cast(ceil(coalesce(max(p99_lateness_seconds), 0)) as integer) from {{ ref('fct_event_lateness') }})
    {%- elif policy == 'max' -%}
        (select cast(coalesce(max(max_lateness_seconds), 0) as integer) from {{ ref('fct_event_lateness') }})
    {%- else -%}
        {{ exceptions.raise_compiler_error("incremental_lookback_policy must be 'max' or 'p99', got " ~ policy) }}
    {%- endif -%}
{% endmacro %}


{#- First session_date touched by the latest incremental sessionization run. Everything from this date
    on is deleted and rebuilt downstream, which also clears sessions that a late event merged away. -#}
{% macro incremental_rebuild_from_date() %}
(
    select min(cast(session_start as date))
    from {{ ref('int_sessionized_events_incr') }}
    where sessionized_at = (select max(sessionized_at) from {{ ref('int_sessionized_events_incr') }})
)
{% endmacro %}
