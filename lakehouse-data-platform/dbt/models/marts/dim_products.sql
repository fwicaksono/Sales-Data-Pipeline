{{ config(materialized='table') }}

SELECT
    product_id,
    category,
    sub_category,
    product_name
FROM {{ source('lakehouse', 'refined_products') }}
