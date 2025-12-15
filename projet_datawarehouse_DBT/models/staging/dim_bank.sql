{{ config(materialized='table') }}

SELECT
    ROW_NUMBER() OVER (ORDER BY bank_name) AS bank_id,
    bank_name
FROM (
    SELECT DISTINCT
        bank_name
    FROM {{ ref('sentiment_analysis') }}
) AS banks