{% macro postgres__snapshot_get_time() -%}
    {%- set snapshot_date = none -%}

    {%- if execute -%}
        {%- set delivery = api.Relation.create(
            database=target.database,
            schema='hst',
            identifier='v_delivery'
        ) -%}
        {%- set result = run_query("SELECT MIN(snapshot_date) FROM " ~ delivery) -%}
        {%- set snapshot_date = result.columns[0].values()[0] -%}
    {%- endif -%}

    {%- if snapshot_date -%}
        '{{ snapshot_date }}'::timestamp without time zone
    {%- else -%}
        {{ current_timestamp() }}::timestamp without time zone
    {%- endif -%}
{%- endmacro %}
