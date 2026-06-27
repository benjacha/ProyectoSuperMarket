{{ config(materialized='view') }}

WITH raw_data AS (
    SELECT * FROM raw_silver
)

SELECT
    transaction_id,
    store_id,
    raw_amount AS amount_local,
    currency_code,
    status_history,
    processed_at,
    batch_id
FROM raw_data
