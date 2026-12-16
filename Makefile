.PHONY: install data build build-incremental replay replay-check snowflake freshness

install:
	pip install -r requirements.txt

data:
	python scripts/generate_events.py

build:
	dbt seed --profiles-dir . && dbt build --profiles-dir .

# Both paths side by side: dynamic-table marts plus the incremental variants, with equivalence tests.
build-incremental:
	dbt seed --profiles-dir . && dbt build --profiles-dir . --vars '{enable_incremental_path: true}'

# Replay the seed as live arrivals and compare lookback policies (writes reports/incremental_replay.md, ~8 min).
replay:
	python scripts/replay_late_arrivals.py --all --cadence-hours 6 --write reports/incremental_replay.md

# CI gate: with the default lookback policy the incremental path must match the full path exactly.
replay-check:
	python scripts/replay_late_arrivals.py --policy max --cadence-hours 24 --check

snowflake:
	pip install dbt-snowflake
	dbt build --profiles-dir . --target snowflake --vars '{use_raw_table: true}' --exclude resource_type:seed

freshness:
	dbt source freshness --profiles-dir . --target snowflake
