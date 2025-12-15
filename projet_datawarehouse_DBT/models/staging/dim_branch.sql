{{ config(materialized='table') }}

SELECT
    ROW_NUMBER() OVER (ORDER BY branch_name) AS branch_id,
    branch_name,
    b.bank_id
FROM (
    SELECT DISTINCT
        branch_name,
        bank_name
    FROM {{ ref('sentiment_analysis') }}
) AS branches
JOIN {{ ref('dim_bank') }} b ON branches.bank_name = b.bank_name