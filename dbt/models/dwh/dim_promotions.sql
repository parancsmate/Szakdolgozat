WITH current_promotions AS (
    SELECT
        promotion_id,
        product_id,
        promotion_name,
        ROUND(
            CASE
                WHEN discount_percent < 1 THEN discount_percent * 100
                ELSE discount_percent
            END
        )::INTEGER AS discount_percent,
        CASE
            WHEN start_date > end_date THEN end_date
            ELSE start_date
        END AS start_date,
        CASE
            WHEN start_date > end_date THEN start_date
            ELSE end_date
        END AS end_date
    FROM {{ ref('hst_promotions') }}
    WHERE dbt_valid_to IS NULL
)

SELECT
    ROW_NUMBER() OVER (ORDER BY promotion_id)::INTEGER AS promotion_key,
    promotion_id,
    product_id,
    discount_percent,
    CASE
        WHEN discount_percent IS NULL THEN 'Ismeretlen'
        WHEN discount_percent <= 15 THEN 'Alacsony'
        WHEN discount_percent <= 30 THEN 'Közepes'
        ELSE 'Magas'
    END AS discount_band,
    promotion_name,
    start_date,
    end_date

FROM current_promotions

UNION ALL

SELECT -1, -1, NULL, NULL, 'Ismeretlen', 'Ismeretlen', NULL, NULL

UNION ALL

SELECT -2, -2, NULL, 0, 'Nincs akció', 'Nincs akció', NULL, NULL
