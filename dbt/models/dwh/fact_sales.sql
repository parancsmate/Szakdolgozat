WITH valid_sales AS (
    SELECT *
    FROM {{ ref('int_sales_validated') }}
    WHERE reject_reason IS NULL
)

SELECT
    ROW_NUMBER() OVER (ORDER BY s.sales_id)::BIGINT AS sales_key,
    s.sales_id,
    TO_CHAR(s.sales_date, 'YYYYMMDD')::INTEGER AS date_key,
    COALESCE(st.store_key, -1) AS store_key,
    CASE
        WHEN s.customer_id IS NULL THEN -2
        ELSE COALESCE(c.customer_key, -1)
    END AS customer_key,
    COALESCE(p.product_key, -1) AS product_key,
    CASE
        WHEN s.promotion_id IS NULL THEN -2
        ELSE COALESCE(pr.promotion_key, -1)
    END AS promotion_key,
    s.quantity,
    s.unit_price,
    (s.unit_price * s.quantity)::NUMERIC(12, 2) AS total_price,
    ROUND(s.unit_price * s.quantity * COALESCE(pr.discount_percent, 0) / 100.0, 2)::NUMERIC(12, 2) AS discount_amount,
    COALESCE(pm.payment_type, 'Ismeretlen') AS payment_type

FROM valid_sales s
LEFT JOIN {{ ref('dim_stores') }} st
    ON s.store_id = st.store_id
    AND s.sales_date >= st.valid_from
    AND s.sales_date < COALESCE(st.valid_to, DATE '9999-12-31')
LEFT JOIN {{ ref('dim_customers') }} c
    ON s.customer_id = c.customer_id
    AND s.sales_date >= c.valid_from
    AND s.sales_date < COALESCE(c.valid_to, DATE '9999-12-31')
LEFT JOIN {{ ref('dim_products') }} p
    ON s.product_id = p.product_id
    AND s.sales_date >= p.valid_from
    AND s.sales_date < COALESCE(p.valid_to, DATE '9999-12-31')
LEFT JOIN {{ ref('dim_promotions') }} pr
    ON s.promotion_id = pr.promotion_id
LEFT JOIN {{ ref('map_payment_type') }} pm
    ON LOWER(TRIM(s.payment_type)) = pm.source_value
