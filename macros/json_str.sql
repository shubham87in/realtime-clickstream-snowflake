{#- Read one string field from the JSON payload, whatever the warehouse stores it as. -#}
{% macro json_str(column, key) %}
    {{ return(adapter.dispatch('json_str', 'clickstream')(column, key)) }}
{% endmacro %}

{% macro default__json_str(column, key) %}
    json_extract_string({{ column }}, '$.{{ key }}')
{% endmacro %}

{% macro snowflake__json_str(column, key) %}
    {#- works for VARIANT (Snowpipe-loaded) and VARCHAR (seeded) payloads -#}
    try_parse_json({{ column }}::string):{{ key }}::string
{% endmacro %}

{% macro postgres__json_str(column, key) %}
    ({{ column }}::json ->> '{{ key }}')
{% endmacro %}
