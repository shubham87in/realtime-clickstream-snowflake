-- How late do events arrive? This sets the lookback for incremental models downstream
-- and shows how stale "real-time" numbers are at each point in the day.
with lateness as (
    select
        event_date,
        {{ dbt.datediff('event_ts', 'ingested_at', 'second') }} as lateness_seconds
    from {{ ref('stg_events') }}
)

select
    event_date,
    count(*) as events,
    sum(case when lateness_seconds > 300 then 1 else 0 end) as late_over_5_min,
    sum(case when lateness_seconds > 86400 then 1 else 0 end) as late_over_1_day,
    percentile_cont(0.5) within group (order by lateness_seconds) as p50_lateness_seconds,
    percentile_cont(0.99) within group (order by lateness_seconds) as p99_lateness_seconds,
    max(lateness_seconds) as max_lateness_seconds
from lateness
group by event_date
