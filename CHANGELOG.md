# Changelog

Changes merged to `main`, newest first. Dates are merge dates (UTC). Each entry links to its pull request; earlier work was committed directly before pull requests were used.

## Unreleased

- **Incremental path vs dynamic tables** ([#1](https://github.com/shubham87in/realtime-clickstream-snowflake/pull/1), 2026-12-16): sessionization and funnel logic moved into shared macros. An opt-in incremental variant (`enable_incremental_path`) sits next to the dynamic-table path, with its lookback sized from `fct_event_lateness`. The README compares cost, freshness and late-event handling.

## Initial version (2026-12-08)

- Synthetic clickstream generator with duplicates and late events.
- dbt project, profiles and a portable JSON macro.
- Dedupe, sessionization and dynamic-table marts.
- Conservation and funnel tests.
- Snowflake landing setup, Makefile, CI and README.
