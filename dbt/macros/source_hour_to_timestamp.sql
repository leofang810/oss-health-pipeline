{# Turns '2026-12-27-5' into the timestamp 2026-12-27 05:00:00. #}
{% macro source_hour_to_timestamp(column) %}
    {{ dbt.dateadd("hour", "cast(substr(" ~ column ~ ", 12) as integer)",
                   "cast(substr(" ~ column ~ ", 1, 10) as timestamp)") }}
{% endmacro %}
