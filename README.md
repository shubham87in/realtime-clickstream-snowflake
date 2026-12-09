# Real-Time Clickstream on Snowflake (dbt + Dynamic Tables)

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
- **Sessionize on event time, not arrival time.** A late event is slotted into the session it belongs to. With dynamic tables, Snowflake recomputes affected rows when it arrives. With incremental models, use a lookback at least as long as the p99 lateness that `fct_event_lateness` reports.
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
```

On Snowflake:

```bash
snowsql -f snowflake/setup.sql                         # raw table, stage, pipe, warehouse
python scripts/generate_events.py --jsonl && snowsql -f snowflake/load.sql
make snowflake                                         # dynamic tables over raw.raw_events
```

For a continuous feed, point the Snowflake Kafka connector (Snowpipe Streaming ingestion) at `raw.raw_events`. The dbt layer doesn't change.

## Layout

```
scripts/generate_events.py   synthetic events with duplicates, late arrivals and a navigation problem
models/staging               dedupe + JSON parsing, raw source with freshness
models/intermediate          sessionization (30-min timeout), next-event lookahead
models/marts                 sessions, daily funnel, navigation friction, lateness
tests/                       conservation, monotonic funnel, ingestion-order checks
snowflake/                   landing table, stage, Snowpipe, load script
```

## License

MIT
