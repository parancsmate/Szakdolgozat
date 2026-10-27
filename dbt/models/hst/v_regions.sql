SELECT DISTINCT
    {{ safe_int('region_id') }} AS region_id,
    {{ clean_text('country') }} AS country,
    {{ clean_text('city') }} AS city

FROM {{ source('staging', 'regions') }}
