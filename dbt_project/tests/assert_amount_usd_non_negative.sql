SELECT *
FROM {{ ref('fct_sales') }}
WHERE amount_usd < 0
