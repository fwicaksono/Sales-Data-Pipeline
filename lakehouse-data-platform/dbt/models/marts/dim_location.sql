{{ config(materialized='table') }}

SELECT
    postal_code,
    city,
    state,
    region,
    `country/region` as country
FROM {{ source('lakehouse', 'refined_location') }}
