SELECT COUNT(*) AS snapshot_date_count
FROM {{ ref('v_delivery') }}
HAVING COUNT(*) <> 1
