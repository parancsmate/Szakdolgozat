{% macro log_run_results(results) %}
    {%- set run_id = var('etl_run_id', '') -%}
    {%- set rows = [] -%}

    {%- if execute and run_id -%}
        {%- for res in results -%}
            {%- set node = res.node -%}
            {%- set path = node.original_file_path -%}

            {%- if path.startswith('models/dwh') -%}
                {%- set layer = 'dwh' -%}
            {%- elif path.startswith('seeds') -%}
                {%- set layer = 'mapping' -%}
            {%- else -%}
                {%- set layer = 'hst' -%}
            {%- endif -%}

            {%- if node.resource_type == 'test' -%}
                {%- set affected = res.failures -%}
            {%- elif res.adapter_response -%}
                {%- set affected = res.adapter_response.get('rows_affected') -%}
            {%- else -%}
                {%- set affected = none -%}
            {%- endif -%}

            {%- if affected is not none and affected < 0 -%}
                {%- set affected = none -%}
            {%- endif -%}

            {%- set message = (res.message or '') | replace("'", "''") -%}

            {%- do rows.append(
                "('" ~ run_id ~ "', '" ~ layer ~ "', '" ~ node.resource_type ~ "', '" ~ node.name ~ "', '"
                ~ res.status ~ "', " ~ (affected if affected is not none else 'NULL')
                ~ ", now() - INTERVAL '" ~ res.execution_time ~ " seconds', now(), "
                ~ ("'" ~ message ~ "'" if message else 'NULL') ~ ")"
            ) -%}
        {%- endfor -%}
    {%- endif -%}

    {%- if rows -%}
        INSERT INTO control.etl_steps
            (run_id, layer, step_type, step_name, status, rows_affected, started_at, finished_at, message)
        VALUES
            {{ rows | join(',\n            ') }}
    {%- else -%}
        SELECT 1
    {%- endif -%}
{% endmacro %}
