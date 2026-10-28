SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER AS date_key,
    d::DATE AS date,
    EXTRACT(YEAR FROM d)::INTEGER AS year,
    EXTRACT(QUARTER FROM d)::INTEGER AS quarter,
    EXTRACT(MONTH FROM d)::INTEGER AS month,
    EXTRACT(DAY FROM d)::INTEGER AS day,
    EXTRACT(WEEK FROM d)::INTEGER AS week,
    EXTRACT(ISODOW FROM d) IN (6, 7) AS is_weekend

FROM GENERATE_SERIES(
    DATE '{{ var("dwh_start_date") }}',
    DATE '{{ var("dwh_end_date") }}',
    INTERVAL '1 day'
) AS d
