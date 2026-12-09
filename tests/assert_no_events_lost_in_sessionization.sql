-- Every deduplicated event must land in exactly one session.
with s as (select sum(events) as n from {{ ref('fct_sessions') }}),
     e as (select count(*) as n from {{ ref('stg_events') }})
select s.n as session_events, e.n as staged_events
from s cross join e
where s.n <> e.n
