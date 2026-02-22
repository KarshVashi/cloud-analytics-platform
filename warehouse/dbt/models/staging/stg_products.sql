{{
    config(
        materialized='view'
    )
}}

{% if target.type == 'redshift' %}

SELECT DISTINCT
    product_id,
    TRIM(product_name) AS product_name,
    TRIM(category)     AS category,
    price
FROM raw.products

{% else %}

SELECT DISTINCT
    CAST(product_id AS INTEGER) AS product_id,
    TRIM(product_name)          AS product_name,
    TRIM(category)              AS category,
    CAST(price AS DOUBLE)       AS price
FROM read_parquet('{{ silver_parquet_path("products") }}')

{% endif %}
