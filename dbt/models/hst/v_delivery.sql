SELECT DISTINCT
    {{ parse_date('snapshot_date') }} AS snapshot_date

FROM (
    SELECT snapshot_date FROM {{ source('staging', 'sales') }}
    UNION
    SELECT snapshot_date FROM {{ source('staging', 'stores') }}
    UNION
    SELECT snapshot_date FROM {{ source('staging', 'loyalty_customers') }}
    UNION
    SELECT snapshot_date FROM {{ source('staging', 'products') }}
    UNION
    SELECT snapshot_date FROM {{ source('staging', 'promotions') }}
    UNION
    SELECT snapshot_date FROM {{ source('staging', 'regions') }}
) d
