{{
    config(
        materialized='incremental',
        unique_key='order_id'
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

{% if is_incremental() %}
-- Only process new orders (orders after the latest order_date in the table)
WHERE o.order_date > (SELECT COALESCE(MAX(order_date), DATE '1900-01-01') FROM {{ this }})
{% endif %}
