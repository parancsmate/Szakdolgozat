SELECT DISTINCT
    {{ safe_int('product_id') }} AS product_id,
    {{ clean_text('product_code') }} AS product_code,
    {{ clean_text('category') }} AS category,
    {{ safe_numeric('unit_price', 12, 2) }} AS unit_price,

    CASE
        WHEN LOWER(TRIM(is_active)) IN ('true', 't', '1', 'igen', 'yes')
            THEN TRUE
        WHEN LOWER(TRIM(is_active)) IN ('false', 'f', '0', 'nem', 'no')
            THEN FALSE
    END AS is_active

FROM {{ source('staging', 'products') }}
