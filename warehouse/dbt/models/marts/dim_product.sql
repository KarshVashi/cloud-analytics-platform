{{
    config(
        materialized='table'
    )
}}

SELECT DISTINCT
    product_id,
    product_name,
    category,
    price
FROM {{ ref('stg_products') }}
