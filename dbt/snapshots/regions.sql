
{% snapshot regions %}

{{
    config(
        target_schema='hst',
        unique_key='region_id',
        strategy='check',
        check_cols=[
            'country',
            'city'
        ]
    )
}}

SELECT
    region_id,
    country,
    city
FROM {{ ref('v_regions') }}

{% endsnapshot %}
