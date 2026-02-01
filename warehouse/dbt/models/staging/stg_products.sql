{{
    config(
        materialized='view'
    )
}}

SELECT
    CAST(product_id AS INTEGER) AS product_id,
    TRIM(product_name) AS product_name,
    TRIM(category) AS category,
    CAST(price AS DOUBLE) AS price
FROM read_parquet('/Users/karsh/projects_2026/cloud-analytics-platform/data/silver/products/**/*.parquet')
