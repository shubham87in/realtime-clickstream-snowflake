-- Landing zone for raw events + a warehouse for the dynamic tables.
use role sysadmin;
create warehouse if not exists clickstream_wh
  warehouse_size = xsmall auto_suspend = 60 auto_resume = true initially_suspended = true;
create database if not exists analytics;
create schema if not exists analytics.raw;
create schema if not exists analytics.clickstream;

create table if not exists analytics.raw.raw_events (
    event_id     string,
    user_id      string,
    event_name   string,
    event_ts     timestamp_ntz,
    ingested_at  timestamp_ntz,
    payload      variant
);

create file format if not exists analytics.raw.json_events type = json;
create stage if not exists analytics.raw.events_stage file_format = analytics.raw.json_events;

-- Snowpipe for continuous loading. For an internal stage, files are queued with
-- `alter pipe ... refresh`; with an S3/GCS/Azure external stage use `auto_ingest = true` instead.
create pipe if not exists analytics.raw.events_pipe as
copy into analytics.raw.raw_events (event_id, user_id, event_name, event_ts, ingested_at, payload)
from (
    select
        $1:event_id::string,
        $1:user_id::string,
        $1:event_name::string,
        $1:event_ts::timestamp_ntz,
        -- The demo keeps the simulated arrival time; in production use metadata$start_scan_time.
        coalesce($1:ingested_at::timestamp_ntz, metadata$start_scan_time::timestamp_ntz),
        $1:payload
    from @analytics.raw.events_stage
);
