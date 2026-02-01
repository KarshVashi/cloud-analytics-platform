{{
    config(
        materialized='table'
    )
}}

SELECT
    order_date,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(quantity) AS total_items,
    SUM(revenue) AS total_revenue,
    SUM(revenue) / COUNT(DISTINCT order_id) AS aov
FROM {{ ref('fct_orders') }}
GROUP BY order_date
ORDER BY order_date DESC
