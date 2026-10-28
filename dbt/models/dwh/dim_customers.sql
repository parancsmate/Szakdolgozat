WITH customer_versions AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY dbt_valid_from) AS version_no
    FROM {{ ref('hst_customers') }}
),

current_regions AS (
    SELECT region_id, city
    FROM {{ ref('hst_regions') }}
    WHERE dbt_valid_to IS NULL
),

customer_attributes AS (
    SELECT
        v.customer_id,
        COALESCE(g.gender, 'Ismeretlen') AS gender,
        CASE
            WHEN v.birth_date > CURRENT_DATE - INTERVAL '110 years'
                AND v.birth_date <= CURRENT_DATE
                THEN v.birth_date
        END AS birth_date,
        COALESCE(r.city, 'Ismeretlen') AS city,
        v.version_no,
        v.dbt_valid_from,
        v.dbt_valid_to
    FROM customer_versions v
    LEFT JOIN {{ ref('map_gender') }} g
        ON LOWER(TRIM(v.gender)) = g.source_value
    LEFT JOIN current_regions r
        ON v.region_id = r.region_id
)

SELECT
    ROW_NUMBER() OVER (ORDER BY customer_id, dbt_valid_from)::INTEGER AS customer_key,
    customer_id,
    gender,
    CASE
        WHEN birth_date IS NULL THEN 'Ismeretlen'
        WHEN DATE_PART('year', AGE(CURRENT_DATE, birth_date)) < 18 THEN 'Ismeretlen'
        WHEN DATE_PART('year', AGE(CURRENT_DATE, birth_date)) <= 24 THEN '18-24'
        WHEN DATE_PART('year', AGE(CURRENT_DATE, birth_date)) <= 34 THEN '25-34'
        WHEN DATE_PART('year', AGE(CURRENT_DATE, birth_date)) <= 44 THEN '35-44'
        WHEN DATE_PART('year', AGE(CURRENT_DATE, birth_date)) <= 54 THEN '45-54'
        WHEN DATE_PART('year', AGE(CURRENT_DATE, birth_date)) <= 64 THEN '55-64'
        ELSE '65+'
    END AS age_group,
    EXTRACT(YEAR FROM birth_date)::INTEGER AS birth_year,
    city,
    CASE
        WHEN version_no = 1 THEN DATE '1900-01-01'
        ELSE dbt_valid_from::DATE
    END AS valid_from,
    dbt_valid_to::DATE AS valid_to

FROM customer_attributes

UNION ALL

SELECT -1, -1, 'Ismeretlen', 'Ismeretlen', NULL, 'Ismeretlen', DATE '1900-01-01', NULL

UNION ALL

SELECT -2, -2, 'Nem törzsvásárló', 'Nem törzsvásárló', NULL, 'Nem törzsvásárló', DATE '1900-01-01', NULL
