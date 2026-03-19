{{ config(materialized='table') }}

SELECT
    product_id,
    product_name,
    category,
    COUNT(CASE WHEN event_type = 'page_view' THEN 1 END) AS views,
    COUNT(CASE WHEN event_type = 'add_to_cart' THEN 1 END) AS cart_adds,
    COUNT(CASE WHEN event_type = 'purchase' THEN 1 END) AS purchases,
    SUM(CASE WHEN event_type = 'purchase' THEN line_total ELSE 0 END) AS total_revenue,
    ROUND(
        COUNT(CASE WHEN event_type = 'purchase' THEN 1 END) * 100.0 /
        NULLIF(COUNT(CASE WHEN event_type = 'page_view' THEN 1 END), 0), 2
    ) AS conversion_rate
FROM {{ ref('stg_events') }}
GROUP BY product_id, product_name, category
ORDER BY total_revenue DESC
