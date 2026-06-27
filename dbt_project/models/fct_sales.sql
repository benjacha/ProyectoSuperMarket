{{ config(materialized='table') }}

WITH staging AS (
    SELECT * FROM {{ ref('stg_sales') }}
),
exchange_rates AS (
    SELECT * FROM {{ ref('ref_exchange_rates') }}
)

SELECT
    s.transaction_id,
    s.store_id,
    s.amount_local,
    s.currency_code,
    r.rate_to_usd,
    (s.amount_local / r.rate_to_usd) AS amount_usd,
    s.status_history,
    s.processed_at
FROM staging s
JOIN exchange_rates r 
    ON s.currency_code = r.currency