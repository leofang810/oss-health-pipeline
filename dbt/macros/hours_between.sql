{# Elapsed hours with decimals. datediff('hour') would count clock hours crossed instead. #}
{% macro hours_between(start_column, end_column) %}
    {{ dbt.datediff(start_column, end_column, "second") }} / 3600.0
{% endmacro %}
