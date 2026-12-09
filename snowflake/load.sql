-- Run from SnowSQL / Snowflake CLI in the repo root after `python scripts/generate_events.py --jsonl`.
put file://events.jsonl @analytics.raw.events_stage auto_compress = true overwrite = true;
alter pipe analytics.raw.events_pipe refresh;
-- Then: dbt build --target snowflake --vars '{use_raw_table: true}'
