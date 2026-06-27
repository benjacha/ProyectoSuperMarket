{{ config(materialized='table') }}

WITH fct_sales AS (
    SELECT * FROM {{ ref('fct_sales') }}
)

SELECT
    store_id,
    DATE(processed_at) AS sale_date,
    SUM(amount_usd) AS total_sales_usd,
    AVG(amount_usd) AS ticket_promedio_usd,
    COUNT(transaction_id) AS total_transactions
FROM fct_sales
GROUP BY 1, 2