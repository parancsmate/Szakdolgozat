
{% snapshot hst_stores %}

{{
    config(
        target_schema='hst',
        alias='stores',
        unique_key='store_id',
        strategy='check',
        check_cols=[
            'store_name',
            'store_type',
            'region_id'
        ]
    )
}}

SELECT
    store_id,
    store_name,
    store_type,
    region_id
FROM {{ ref('v_stores') }}

{% endsnapshot %}
