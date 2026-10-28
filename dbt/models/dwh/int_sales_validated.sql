{{ config(materialized='ephemeral') }}

SELECT
    *,
    CASE
        WHEN sales_date IS NULL
            THEN 'Hiányzó dátum'
        WHEN sales_date NOT BETWEEN DATE '{{ var("dwh_start_date") }}' AND DATE '{{ var("dwh_end_date") }}'
            THEN 'Érvénytelen dátum'
        WHEN quantity IS NULL OR quantity <= 0
            THEN 'Érvénytelen mennyiség'
        WHEN unit_price IS NULL OR unit_price <= 0
            THEN 'Érvénytelen ár'
    END AS reject_reason

FROM {{ ref('hst_sales') }}
