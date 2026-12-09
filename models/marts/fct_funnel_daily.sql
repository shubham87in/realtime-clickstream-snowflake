{{ config(
    materialized='dynamic_table' if target.type == 'snowflake' else 'table',
    target_lag=var('target_lag'),
    snowflake_warehouse=var('dt_warehouse'),
) }}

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
from {{ ref('fct_sessions') }}
group by session_date
