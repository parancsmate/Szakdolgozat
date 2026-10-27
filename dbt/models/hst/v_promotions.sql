SELECT DISTINCT
    {{ safe_int('promotion_id') }} AS promotion_id,
    {{ safe_int('product_id') }} AS product_id,
    {{ clean_text('promotion_name') }} AS promotion_name,
    {{ safe_numeric('discount_percent', 7, 4) }} AS discount_percent,
    {{ parse_date('start_date') }} AS start_date,
    {{ parse_date('end_date') }} AS end_date

FROM {{ source('staging', 'promotions') }}
