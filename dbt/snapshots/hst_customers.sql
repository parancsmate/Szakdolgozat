
{% snapshot hst_customers %}

{{
    config(
        target_schema='hst',
        alias='customers',
        unique_key='customer_id',
        strategy='check',
        check_cols=[
            'first_name',
            'last_name',
            'gender',
            'birth_date',
            'region_id'
        ]
    )
}}

SELECT
    customer_id,
    first_name,
    last_name,
    gender,
    birth_date,
    region_id
FROM {{ ref('v_customers') }}

{% endsnapshot %}
