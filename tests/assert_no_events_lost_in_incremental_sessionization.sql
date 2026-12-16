{{ config(enabled=var('enable_incremental_path', false)) }}
-- Same conservation rule as the dynamic-table path. Holds on a fresh build; after a replay with a
-- lookback shorter than the lateness it would fail, which is the point of sizing the lookback.
with s as (select sum(events) as n from {{ ref('fct_sessions_incr') }}),
     e as (select count(*) as n from {{ ref('stg_events') }})
select s.n as session_events, e.n as staged_events
from s cross join e
where s.n <> e.n
