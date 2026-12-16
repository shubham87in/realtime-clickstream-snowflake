{{ config(
    materialized='dynamic_table' if target.type == 'snowflake' else 'table',
    target_lag=var('target_lag'),
    snowflake_warehouse=var('dt_warehouse'),
) }}

{{ funnel_daily_select(ref('fct_sessions')) }}
