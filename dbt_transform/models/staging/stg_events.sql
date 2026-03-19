{{ config(materialized='view') }}

SELECT
    event_id,
    event_type,
    timestamp,
    user_id,
    session_id,
    product_id,
    product_name,
    category,
    CAST(price AS DECIMAL(10, 2)) AS price,
    CAST(quantity AS INTEGER) AS quantity,
    CAST(price * quantity AS DECIMAL(10, 2)) AS line_total,
    device,
    browser,
    country,
    referrer,
    _processed_at
FROM silver_events
WHERE event_id IS NOT NULL
