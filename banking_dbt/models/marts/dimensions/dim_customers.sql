{{ config(materialized='table') }}

WITH source_data AS (
    SELECT
        -- {{ dbt_utils.generate_surrogate_key(['customer_id', 'dbt_valid_from']) }} as customer_pk,
        customer_id,
        first_name,
        last_name,
        email,
        created_at,
        dbt_valid_from   AS effective_from,
        dbt_valid_to     AS effective_to,
        CASE WHEN dbt_valid_to IS NULL THEN TRUE ELSE FALSE END AS is_current
    FROM {{ ref('customers_snapshot') }}
)

SELECT * FROM source_data