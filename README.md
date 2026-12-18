# Real-Time Clickstream on Snowflake (dbt + Dynamic Tables)

[![ci](https://github.com/shubham87in/realtime-clickstream-snowflake/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/shubham87in/realtime-clickstream-snowflake/actions/workflows/ci.yml)

**Product-funnel analytics from raw clickstream: dedupe at-least-once deliveries, sessionize by event time so late events land in the right session, and find where users get lost between apps. Served on Snowflake as dynamic tables with a one-minute target lag.**

This is a public, synthetic rebuild of the kind of clickstream work I've done after a product launch: instrument the product, land events continuously, and answer *"is the new UI intuitive, and where do users drop off?"* The answer here, as in real life, was cross-app navigation.

## What the data says (synthetic, Nov 2026)

| Finding | Evidence |
|---|---|
| The publish step loses most users | Ordered funnel: 3,949 sessions → 2,759 create a project (70%) → 2,060 run a query (75%) → **807 publish a dashboard (39%)** |
| Switching from **notebooks** to dashboards is where they get lost | **26%** of notebook→dashboard switches are followed by a feature search within 2 minutes, vs **9%** from the SQL editor (`fct_navigation_friction`) |
| Searching predicts failure | Sessions that switched apps and had to search published **49%** of the time vs **80%** for those that didn't |
| "Real-time" needs a lookback | 3.7% of events arrive more than 5 minutes late and 0.5% more than a day late (offline desktop clients), up to 48 h (`fct_event_lateness`) |

## Architecture

```mermaid
flowchart LR
    P[Product clients<br/>web · desktop] -->|events| L[Snowpipe / Kafka connector<br/>at-least-once]
    L --> R[(raw.raw_events<br/>VARIANT payload)]
    R --> S[stg_events · view<br/>dedupe by event_id · parse JSON]
    S --> I[int_sessionized_events<br/>dynamic table · lag downstream]
    I --> F1[fct_sessions<br/>ordered funnel milestones]
    F1 --> F2[fct_funnel_daily]
    I --> F3[fct_navigation_friction]
    S --> F4[fct_event_lateness]
    F1 & F2 & F3 -.->|target_lag 1 minute| D[Dashboards]
```

On Snowflake every intermediate and mart model is a **dynamic table**: marts carry `target_lag = '1 minute'`, intermediates use `downstream`, so Snowflake refreshes only as often as consumers need. Locally the same models build as DuckDB tables; materialization switches on `target.type`.

## Engineering choices worth a look

- **Dedupe before anything else.** Delivery is at-least-once, so `stg_events` keeps the first delivery per `event_id` (`row_number()` over ingestion time). About 1% of the seed rows are duplicates.
- **Sessionize on event time, not arrival time.** A late event is slotted into the session it belongs to. With dynamic tables, Snowflake recomputes affected rows when it arrives. With incremental models, the lookback has to cover the lateness `fct_event_lateness` reports; [below](#dynamic-tables-vs-incremental) the replay shows what a p99-sized lookback costs in correctness.
- **Ordered funnel.** A step counts only if it happened after every earlier step in the session, generated from the `funnel_steps` var with Jinja. A singular test asserts the funnel can never widen.
- **Conservation tests.** Every staged event lands in exactly one session, and no event is ingested before it happened.
- **Portable JSON parsing.** `json_str()` dispatches to `try_parse_json(...):key::string` on Snowflake (works for VARIANT and VARCHAR), `json_extract_string` on DuckDB, and `->>` on Postgres.
- **Source freshness.** `raw_events` warns at 10 minutes and errors at 60 (`make freshness`).

## Run it

Locally (DuckDB, no accounts):

```bash
git clone https://github.com/shubham87in/realtime-clickstream-snowflake && cd realtime-clickstream-snowflake
python -m venv .venv && source .venv/bin/activate
make install
make build        # seeds + models + tests
make build-incremental   # also build the incremental path + equivalence tests
make replay       # replay late arrivals, compare lookback policies (~8 min)
```

On Snowflake:

```bash
snowsql -f snowflake/setup.sql                         # raw table, stage, pipe, warehouse
python scripts/generate_events.py --jsonl && snowsql -f snowflake/load.sql
make snowflake                                         # dynamic tables over raw.raw_events
```

For a continuous feed, point the Snowflake Kafka connector (Snowpipe Streaming ingestion) at `raw.raw_events`. The dbt layer doesn't change.

## Dynamic tables vs incremental

The sessionization and funnel models also exist as an incremental variant (`models/incremental/`), built only with `--vars '{enable_incremental_path: true}'`. Both paths call the same session and funnel macros (`macros/clickstream_logic.sql`), so they can differ only in how much data they recompute, never in what they compute.

**How the incremental path works.** Each run re-sessionizes events with `event_ts >= max(event_ts already loaded) - lookback`. If a user's last session ended within one session timeout of that boundary, their window is pulled back to that session's start, so it's rebuilt whole. `session_id` is `user_id` + session start time, which stays stable when only part of a user's history is recomputed. Downstream, `fct_sessions_incr` and `fct_funnel_daily_incr` delete and rebuild every `session_date` from the first one the run touched (delete-then-append rather than merge, so a session that a late event merged into an earlier one disappears instead of lingering).

**Lookback sized from `fct_event_lateness`.** `incremental_lookback_policy: max` (default) uses the worst lateness observed so far; `p99` uses the worst daily p99; `incremental_lookback_seconds: <n>` fixes it.

**Why not dbt's `microbatch` strategy?** Microbatch processes independent `event_time` batches (say, one per day) and reprocesses the last N. Sessionization isn't batch-local: whether an event starts a session depends on the user's previous event, and sessions cross midnight, so day batches would cut sessions at the edges. The incremental model keeps microbatch's idea, a lookback in event time, but anchors it per user.

**Replay.** `make replay` feeds the seed in as live arrivals: the warehouse clock advances 6 h per run, each run sees only events ingested before the clock, and at the end the full path is built over the same data and compared ([reports/incremental_replay.md](reports/incremental_replay.md)):

| Lookback | Avg rows re-sessionized / run | Avg rows a full recompute reads / run | Events dropped | Events in wrong session | Funnel days differing | Publish sessions (incr vs full) |
|---|---:|---:|---:|---:|---:|---|
| policy=max | 1,087 | 7,623 | 0 of 14,344 | 0 | 0 | 807 vs 807 |
| policy=p99 | 441 | 7,623 | 65 | 35 | 18 of 28 | 797 vs 807 |
| fixed 6 h | 324 | 7,623 | 74 | 52 | 23 of 28 | 795 vs 807 |

The p99-sized lookback looks reasonable and does 60% less work, but the ~0.5% of events from offline desktop clients arrive 24–48 h late. Dropping them moves the publish count on 18 of 28 days. CI runs the same replay at a 24 h cadence with the default policy and fails if the incremental path differs from the full path at all (`make replay-check`).

| | Dynamic tables (default) | Incremental (`enable_incremental_path`) |
|---|---|---|
| **Freshness** | `target_lag = '1 minute'` on marts; Snowflake schedules refreshes | As fresh as the job schedule plus run time; you own the scheduler |
| **Late events** | Handled at any lateness: the table is defined by its query, so Snowflake recomputes whatever changed | Correct only within the lookback; anything later is dropped until a `--full-refresh` (schedule one, e.g. weekly) |
| **Cost** | Warehouse time for every refresh at the target lag; whether a refresh is incremental or full depends on the query (`refresh_mode` in `SHOW DYNAMIC TABLES`) | Re-sessionizes only the lookback window (about 14% of rows per run in the replay with `policy=max`), on a schedule you pick |
| **Works on** | Snowflake only (other targets build tables) | Any adapter with `delete+insert` and `append` |

Rule of thumb: dynamic tables when dashboards need minute-level freshness and lateness has a long tail; incremental when hourly or daily is fresh enough, you want to control spend per run, and the lookback covers your observed lateness. Credits weren't measured: this repo's CI runs on DuckDB, and the Snowflake side of both paths hasn't been run against a live account yet.

## Layout

```
scripts/generate_events.py   synthetic events with duplicates, late arrivals and a navigation problem
models/staging               dedupe + JSON parsing, raw source with freshness
models/intermediate          sessionization (30-min timeout), next-event lookahead
models/marts                 sessions, daily funnel, navigation friction, lateness
models/incremental           incremental sessionization + funnel (enable_incremental_path)
macros/clickstream_logic.sql session/funnel logic shared by both paths, lookback sizing
scripts/replay_late_arrivals.py  replays arrivals, compares the incremental path with the full path
tests/                       conservation, monotonic funnel, ingestion-order checks
snowflake/                   landing table, stage, Snowpipe, load script
```

## License

MIT
