{{
    config(
        materialized='view'
    )
}}

SELECT
    CAST(order_id AS INTEGER) AS order_id,
    CAST(customer_id AS INTEGER) AS customer_id,
    CAST(product_id AS INTEGER) AS product_id,
    CAST(quantity AS INTEGER) AS quantity,
    CAST(order_timestamp AS TIMESTAMP) AS order_timestamp,
    CAST(order_date AS DATE) AS order_date
FROM read_parquet('/Users/karsh/projects_2026/cloud-analytics-platform/data/silver/orders/**/*.parquet')
