SELECT DISTINCT
    {{ safe_int('store_id') }} AS store_id,
    {{ clean_text('store_name') }} AS store_name,
    {{ clean_text('store_type') }} AS store_type,
    {{ safe_int('region_id') }} AS region_id

FROM {{ source('staging', 'stores') }}
