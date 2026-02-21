{{
    config(
        materialized='table'
    )
}}

SELECT
    o.order_id,
    o.order_timestamp,
    o.order_date,
    o.customer_id,
    o.product_id,
    o.quantity,
    p.price AS unit_price,
    o.quantity * p.price AS revenue
FROM {{ ref('stg_orders') }} o
JOIN {{ ref('stg_products') }} p
    ON o.product_id = p.product_id
