{{
    config(
        materialized='view'
    )
}}

{% if target.type == 'redshift' %}

SELECT
    order_id,
    customer_id,
    product_id,
    quantity,
    order_timestamp,
    order_date
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY order_timestamp DESC
        ) AS rn
    FROM raw.orders
) sub
WHERE rn = 1

{% else %}

SELECT
    order_id,
    customer_id,
    product_id,
    quantity,
    order_timestamp,
    order_date
FROM (
    SELECT
        CAST(order_id AS INTEGER)        AS order_id,
        CAST(customer_id AS INTEGER)     AS customer_id,
        CAST(product_id AS INTEGER)      AS product_id,
        CAST(quantity AS INTEGER)        AS quantity,
        CAST(order_timestamp AS TIMESTAMP) AS order_timestamp,
        CAST(order_date AS DATE)         AS order_date,
        ROW_NUMBER() OVER (
            PARTITION BY CAST(order_id AS INTEGER)
            ORDER BY CAST(order_timestamp AS TIMESTAMP) DESC
        ) AS rn
    FROM read_parquet('{{ silver_parquet_path("orders") }}')
) sub
WHERE rn = 1

{% endif %}
