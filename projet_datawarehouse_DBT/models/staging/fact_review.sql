{{ config(materialized='table') }}

SELECT DISTINCT ON (sa.reviews_text)
    sa.id AS review_id,
    b.bank_id,
    br.branch_id,
    l.location_id,
    s.sentiment_id,
    TO_DATE(sa.reviews_date, 'DD/MM/YYYY') AS review_date,
    sa.rating,
    sa.topic_label,
     reviews_text
FROM {{ ref('sentiment_analysis') }} sa
JOIN {{ ref('dim_bank') }} b ON sa.bank_name = b.bank_name
JOIN {{ ref('dim_branch') }} br ON sa.branch_name = br.branch_name
JOIN {{ ref('dim_location') }} l ON sa.city = l.city AND sa.location = l.location
JOIN {{ ref('dim_sentiment') }} s ON sa.sentiment = s.sentiment_category