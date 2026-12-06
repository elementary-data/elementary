{% macro get_elementary_database_and_schema() %}
    {% do return(adapter.dispatch('get_elementary_database_and_schema', 'elementary_cli')()) %}
{% endmacro %}

{% macro default__get_elementary_database_and_schema() %}
    {% set database, schema = elementary.target_database(), target.schema %}
    {% if database %}
        {% do return(database ~ '.' ~ schema) %}
    {% else %}
        {% do return(schema) %}
    {% endif %}
{% endmacro %}

{# ClickHouse has no database level: the dbt schema is the ClickHouse database #}
{% macro clickhouse__get_elementary_database_and_schema() %}
    {% do return(target.schema) %}
{% endmacro %}
