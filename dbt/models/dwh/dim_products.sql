WITH product_versions AS (
    SELECT
        p.product_id,
        p.product_code,
        COALESCE(c.category, 'Ismeretlen') AS category,
        ABS(p.unit_price) AS unit_price,
        p.is_active,
        p.dbt_valid_from,
        p.dbt_valid_to,
        ROW_NUMBER() OVER (PARTITION BY p.product_id ORDER BY p.dbt_valid_from) AS version_no
    FROM {{ ref('hst_products') }} p
    LEFT JOIN {{ ref('map_category') }} c
        ON LOWER(TRIM(p.category)) = c.source_value
),

band_limits AS (
    SELECT
        category,
        PERCENTILE_CONT(1.0 / 3) WITHIN GROUP (ORDER BY unit_price) AS low_limit,
        PERCENTILE_CONT(2.0 / 3) WITHIN GROUP (ORDER BY unit_price) AS high_limit
    FROM product_versions
    WHERE dbt_valid_to IS NULL
        AND unit_price > 0
        AND category <> 'Ismeretlen'
    GROUP BY category
)

SELECT
    ROW_NUMBER() OVER (ORDER BY v.product_id, v.dbt_valid_from)::INTEGER AS product_key,
    v.product_id,
    v.product_code,
    v.category,
    v.unit_price,
    CASE
        WHEN b.category IS NULL OR v.unit_price IS NULL OR v.unit_price <= 0 THEN 'Ismeretlen'
        WHEN v.unit_price <= b.low_limit THEN 'Olcsó'
        WHEN v.unit_price <= b.high_limit THEN 'Közép'
        ELSE 'Prémium'
    END AS price_band,
    v.is_active,
    CASE
        WHEN v.version_no = 1 THEN DATE '1900-01-01'
        ELSE v.dbt_valid_from::DATE
    END AS valid_from,
    v.dbt_valid_to::DATE AS valid_to

FROM product_versions v
LEFT JOIN band_limits b
    ON v.category = b.category

UNION ALL

SELECT -1, -1, 'Ismeretlen', 'Ismeretlen', NULL, 'Ismeretlen', NULL, DATE '1900-01-01', NULL
