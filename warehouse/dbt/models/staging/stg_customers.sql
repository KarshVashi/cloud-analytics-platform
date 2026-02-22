{{
    config(
        materialized='view'
    )
}}

{% if target.type == 'redshift' %}

SELECT
    customer_id,
    TRIM(first_name)   AS first_name,
    TRIM(last_name)    AS last_name,
    LOWER(TRIM(email)) AS email,
    TRIM(country)      AS country,
    signup_date
FROM raw.customers

{% else %}

SELECT
    CAST(customer_id AS INTEGER) AS customer_id,
    TRIM(first_name)             AS first_name,
    TRIM(last_name)              AS last_name,
    LOWER(TRIM(email))           AS email,
    TRIM(country)                AS country,
    CAST(signup_date AS DATE)    AS signup_date
FROM read_parquet('{{ silver_parquet_path("customers") }}')

{% endif %}
