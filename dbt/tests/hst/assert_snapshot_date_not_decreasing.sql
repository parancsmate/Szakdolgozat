{%- set snapshots = [
    ref('hst_customers'),
    ref('hst_products'),
    ref('hst_promotions'),
    ref('hst_regions'),
    ref('hst_stores')
] -%}

{%- set existing = [] -%}
{%- if execute -%}
    {%- for rel in snapshots -%}
        {%- if adapter.get_relation(rel.database, rel.schema, rel.identifier) -%}
            {%- do existing.append(rel) -%}
        {%- endif -%}
    {%- endfor -%}
{%- endif -%}

SELECT d.snapshot_date
FROM {{ ref('v_delivery') }} d
{%- if existing %}
WHERE d.snapshot_date < (
    SELECT MAX(s.dbt_valid_from)::DATE
    FROM (
        {%- for rel in existing %}
        SELECT MAX(dbt_valid_from) AS dbt_valid_from FROM {{ rel }}
        {%- if not loop.last %}
        UNION ALL
        {%- endif %}
        {%- endfor %}
    ) s
)
{%- else %}
WHERE FALSE
{%- endif %}
