{{ config(materialized='incremental', unique_key='transaction_id', on_schema_change='append_new_columns') }}

WITH deduplicated_transactions AS (
    SELECT *
    FROM {{ ref('stg_transactions') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY transaction_id 
        ORDER BY transaction_time DESC
    ) = 1
)

SELECT
    t.transaction_id,
    t.account_id,
    a.customer_id,
    t.amount,
    t.related_account_id,
    t.status,
    t.transaction_type,
    t.transaction_time,
    CURRENT_TIMESTAMP AS load_timestamp
FROM deduplicated_transactions t
LEFT JOIN {{ ref('stg_accounts') }} a
    ON t.account_id = a.account_id