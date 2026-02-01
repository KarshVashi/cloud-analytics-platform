{{
    config(
        materialized='table'
    )
}}

SELECT
    customer_id,
    first_name,
    last_name,
    first_name || ' ' || last_name AS customer_name,
    email,
    country,
    signup_date
FROM {{ ref('stg_customers') }}
