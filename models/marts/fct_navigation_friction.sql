{{ config(
    materialized='dynamic_table' if target.type == 'snowflake' else 'table',
    target_lag=var('target_lag'),
    snowflake_warehouse=var('dt_warehouse'),
) }}

-- An app switch followed quickly by a feature search means the user couldn't find what they came for.
with switches as (
    select
        from_app,
        to_app,
        case
            when next_event_name = 'feature_search'
             and {{ dbt.datediff('event_ts', 'next_event_ts', 'second') }} <= {{ var('search_after_switch_seconds') }}
            then 1 else 0
        end as searched_after_switch
    from {{ ref('int_sessionized_events') }}
    where event_name = 'app_switch'
)

select
    from_app,
    to_app,
    count(*) as switches,
    sum(searched_after_switch) as switches_followed_by_search,
    cast(sum(searched_after_switch) as {{ dbt.type_float() }}) / count(*) as friction_rate
from switches
group by from_app, to_app
