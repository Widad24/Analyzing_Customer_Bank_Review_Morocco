{{ config(materialized='table') }}

SELECT
    ROW_NUMBER() OVER (ORDER BY city) AS location_id,
    city,
    location
FROM (
    SELECT DISTINCT
        city,
        location
    FROM {{ ref('sentiment_analysis') }}
) AS locations