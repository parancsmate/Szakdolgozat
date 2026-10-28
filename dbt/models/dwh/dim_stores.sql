WITH store_versions AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY store_id ORDER BY dbt_valid_from) AS version_no
    FROM {{ ref('hst_stores') }}
),

current_regions AS (
    SELECT region_id, city, country
    FROM {{ ref('hst_regions') }}
    WHERE dbt_valid_to IS NULL
)

SELECT
    ROW_NUMBER() OVER (ORDER BY v.store_id, v.dbt_valid_from)::INTEGER AS store_key,
    v.store_id,
    v.store_name,
    COALESCE(t.store_type, 'Ismeretlen') AS store_type,
    COALESCE(r.city, 'Ismeretlen') AS city,
    COALESCE(r.country, 'Ismeretlen') AS country,
    CASE
        WHEN v.version_no = 1 THEN DATE '1900-01-01'
        ELSE v.dbt_valid_from::DATE
    END AS valid_from,
    v.dbt_valid_to::DATE AS valid_to

FROM store_versions v
LEFT JOIN {{ ref('map_store_type') }} t
    ON LOWER(TRIM(v.store_type)) = t.source_value
LEFT JOIN current_regions r
    ON v.region_id = r.region_id

UNION ALL

SELECT
    -1,
    -1,
    'Ismeretlen',
    'Ismeretlen',
    'Ismeretlen',
    'Ismeretlen',
    DATE '1900-01-01',
    NULL
