{{ config(materialized='table') }}

SELECT
    CAST(timestamp AS DATE) AS order_date,
    category,
    COUNT(*) AS num_purchases,
    SUM(line_total) AS total_revenue,
    ROUND(AVG(line_total), 2) AS avg_order_value,
    COUNT(DISTINCT user_id) AS unique_buyers
FROM {{ ref('stg_events') }}
WHERE event_type = 'purchase' AND quantity > 0
GROUP BY CAST(timestamp AS DATE), category
ORDER BY order_date DESC, total_revenue DESC
