.PHONY: install data build snowflake freshness

install:
	pip install -r requirements.txt

data:
	python scripts/generate_events.py

build:
	dbt seed --profiles-dir . && dbt build --profiles-dir .

snowflake:
	pip install dbt-snowflake
	dbt build --profiles-dir . --target snowflake --vars '{use_raw_table: true}' --exclude resource_type:seed

freshness:
	dbt source freshness --profiles-dir . --target snowflake
