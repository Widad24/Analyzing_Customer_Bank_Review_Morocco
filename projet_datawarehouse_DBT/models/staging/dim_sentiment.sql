{{ config(materialized='table') }}

SELECT
    ROW_NUMBER() OVER (ORDER BY sentiment, sentiment_score) AS sentiment_id,
    sentiment AS sentiment_category,
    sentiment_score
FROM (
    SELECT DISTINCT
        sentiment,
        sentiment_score
    FROM {{ ref('sentiment_analysis') }}
) AS sentiments