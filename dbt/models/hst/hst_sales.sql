{{ config(
    materialized='incremental',
    unique_key='sales_id',
    alias='sales'
) }}

SELECT DISTINCT
    {{ safe_int('sales_id') }} AS sales_id,
    {{ parse_date('sales_date') }} AS sales_date,
    {{ safe_int('store_id') }} AS store_id,
    {{ safe_int('customer_id') }} AS customer_id,
    {{ safe_int('product_id') }} AS product_id,
    {{ safe_int('promotion_id') }} AS promotion_id,
    {{ safe_int('quantity') }} AS quantity,
    {{ safe_numeric('unit_price', 12, 2) }} AS unit_price,
    {{ safe_numeric('total_price', 12, 2) }} AS total_price,
    {{ clean_text('payment_type') }} AS payment_type

FROM {{ source('staging', 'sales') }}
