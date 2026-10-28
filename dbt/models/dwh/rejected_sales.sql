SELECT
    sales_id,
    sales_date,
    store_id,
    customer_id,
    product_id,
    promotion_id,
    quantity,
    unit_price,
    total_price,
    payment_type,
    reject_reason

FROM {{ ref('int_sales_validated') }}
WHERE reject_reason IS NOT NULL
