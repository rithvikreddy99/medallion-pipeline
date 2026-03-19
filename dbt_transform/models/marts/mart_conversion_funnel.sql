{{ config(materialized='table') }}

WITH funnel AS (
    SELECT
        CAST(timestamp AS DATE) AS event_date,
        COUNT(CASE WHEN event_type = 'page_view' THEN 1 END) AS page_views,
        COUNT(CASE WHEN event_type = 'search' THEN 1 END) AS searches,
        COUNT(CASE WHEN event_type = 'add_to_cart' THEN 1 END) AS add_to_carts,
        COUNT(CASE WHEN event_type = 'remove_from_cart' THEN 1 END) AS remove_from_carts,
        COUNT(CASE WHEN event_type = 'purchase' THEN 1 END) AS purchases,
        COUNT(DISTINCT user_id) AS unique_users,
        COUNT(DISTINCT session_id) AS unique_sessions
    FROM {{ ref('stg_events') }}
    GROUP BY CAST(timestamp AS DATE)
)

SELECT
    *,
    ROUND(add_to_carts * 100.0 / NULLIF(page_views, 0), 2) AS view_to_cart_rate,
    ROUND(purchases * 100.0 / NULLIF(add_to_carts, 0), 2) AS cart_to_purchase_rate,
    ROUND(purchases * 100.0 / NULLIF(page_views, 0), 2) AS overall_conversion_rate
FROM funnel
ORDER BY event_date DESC
