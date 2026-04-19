{{ config(materialized='incremental', incremental_strategy='merge', unique_key='row_id') }}

SELECT
    row_id,
    order_id,
    to_date(order_date, 'yyyy-MM-dd') as order_date,
    to_date(ship_date, 'dd/MM/yyyy') as ship_date,
    ship_mode,
    customer_id,
    segment,
    postal_code,
    product_id,
    sales,
    quantity,
    discount,
    profit,
    year,
    month
FROM {{ source('lakehouse', 'refined_orders') }}

{% if is_incremental() %}
-- Process incremental batches comparing max observed year and month
WHERE (year > (SELECT MAX(year) FROM {{ this }})) OR
      (year = (SELECT MAX(year) FROM {{ this }}) AND month > (SELECT MAX(month) FROM {{ this }}))
{% endif %}
