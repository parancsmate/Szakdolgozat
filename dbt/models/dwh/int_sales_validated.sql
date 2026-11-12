{{ config(materialized='ephemeral') }}

SELECT
    s.*,
    p.product_key,
    p.unit_price AS list_price,
    CASE
        WHEN s.sales_date IS NULL
            THEN 'Hiányzó dátum'
        WHEN s.sales_date NOT BETWEEN DATE '{{ var("dwh_start_date") }}' AND DATE '{{ var("dwh_end_date") }}'
            THEN 'Érvénytelen dátum'
        WHEN s.quantity IS NULL OR s.quantity <= 0
            THEN 'Érvénytelen mennyiség'
        WHEN s.unit_price <= 0
            OR (s.unit_price IS NULL AND (p.unit_price IS NULL OR p.unit_price <= 0))
            THEN 'Érvénytelen ár'
    END AS reject_reason

FROM {{ ref('hst_sales') }} s
LEFT JOIN {{ ref('dim_products') }} p
    ON s.product_id = p.product_id
    AND s.sales_date >= p.valid_from
    AND s.sales_date < COALESCE(p.valid_to, DATE '9999-12-31')
