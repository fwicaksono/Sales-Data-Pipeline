{{ config(materialized='table') }}

SELECT
    customer_id,
    customer_name
FROM {{ source('lakehouse', 'refined_customers') }}
