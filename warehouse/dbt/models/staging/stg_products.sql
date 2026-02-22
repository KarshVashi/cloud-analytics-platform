{{
    config(
        materialized='view'
    )
}}

SELECT DISTINCT
    CAST(product_id AS INTEGER) AS product_id,
    TRIM(product_name) AS product_name,
    TRIM(category) AS category,
    CAST(price AS DOUBLE) AS price
FROM read_parquet('{{ silver_parquet_path("products") }}')
