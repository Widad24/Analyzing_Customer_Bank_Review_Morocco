{{ config(materialized='table') }}

WITH sentiment_analysis AS (
    SELECT 
        id,
        city,
        branch_name,
        location,
        user_b,
        rating,
        reviews_date,
        bank_name,
        reviews_text,
        language,
        detect_sentiment(reviews_text) AS sentiment_score
    FROM {{ ref('detect_language') }}
),
classified_reviews AS (
    SELECT 
        id,
        city,
        branch_name,
        location,
        user_b,
        rating,
        reviews_date,
        bank_name,
        reviews_text,
        language,
        sentiment_score,
        CASE
            WHEN sentiment_score > 0.1 THEN 'Positive'
            WHEN sentiment_score < -0.1 THEN 'Negative'
            ELSE 'Neutral'
        END AS sentiment
    FROM sentiment_analysis
)
SELECT * 
FROM classified_reviews
WHERE reviews_date IS NOT NULL
