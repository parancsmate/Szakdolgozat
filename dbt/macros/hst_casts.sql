{% macro clean_text(column) -%}
    NULLIF(TRIM({{ column }}), '')
{%- endmacro %}


{% macro safe_int(column) -%}
    CASE
        WHEN TRIM({{ column }}) ~ '^-?\d{1,9}(\.0+)?$'
            THEN TRIM({{ column }})::NUMERIC::INTEGER
    END
{%- endmacro %}


{% macro safe_numeric(column, precision=12, scale=2) -%}
    CASE
        WHEN TRIM({{ column }}) ~ '^-?\d{1,{{ precision - scale }}}(\.\d+)?$'
            THEN TRIM({{ column }})::NUMERIC({{ precision }}, {{ scale }})
    END
{%- endmacro %}


{% macro parse_date(column) -%}
    CASE
        WHEN TRIM({{ column }}) ~ '^\d{4}-\d{2}-\d{2}$'
            THEN TO_DATE(TRIM({{ column }}), 'YYYY-MM-DD')
        WHEN TRIM({{ column }}) ~ '^\d{2}/\d{2}/\d{4}$'
            THEN TO_DATE(TRIM({{ column }}), 'DD/MM/YYYY')
        WHEN TRIM({{ column }}) ~ '^\d{2}-\d{2}-\d{4}$'
            THEN TO_DATE(TRIM({{ column }}), 'MM-DD-YYYY')
        WHEN TRIM({{ column }}) ~ '^[A-Za-z]+ \d{1,2}, \d{4}$'
            THEN TO_DATE(TRIM({{ column }}), 'FMMonth DD, YYYY')
        WHEN TRIM({{ column }}) ~ '^\d{1,2} [A-Za-z]+ \d{4}$'
            THEN TO_DATE(TRIM({{ column }}), 'DD FMMonth YYYY')
    END
{%- endmacro %}
