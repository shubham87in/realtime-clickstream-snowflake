{{ config(
    materialized='dynamic_table' if target.type == 'snowflake' else 'table',
    target_lag=var('target_lag'),
    snowflake_warehouse=var('dt_warehouse'),
) }}

{{ sessions_select(ref('int_sessionized_events')) }}
