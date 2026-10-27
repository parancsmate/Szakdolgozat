SELECT DISTINCT
    {{ safe_int('customer_id') }} AS customer_id,
    {{ clean_text('first_name') }} AS first_name,
    {{ clean_text('last_name') }} AS last_name,
    {{ clean_text('gender') }} AS gender,
    {{ parse_date('birth_date') }} AS birth_date,
    {{ safe_int('region_id') }} AS region_id

FROM {{ source('staging', 'loyalty_customers') }}
