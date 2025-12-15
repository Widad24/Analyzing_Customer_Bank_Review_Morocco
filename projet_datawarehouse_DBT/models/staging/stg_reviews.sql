WITH deduplicated_reviews AS (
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
        ROW_NUMBER() OVER (PARTITION BY user_b, reviews_text ORDER BY reviews_date DESC) AS row_num
    FROM reviews
),
transformed_reviews AS (
    SELECT 
        id,
        city,
        branch_name,
        location,
        user_b,
        CAST(REGEXP_REPLACE(rating::text, '[^\d]', '', 'g') AS INTEGER) AS rating, 
        TO_CHAR(
            CASE
                WHEN reviews_date ~ 'il y a [0-9]+ seconde' THEN 
                    CURRENT_TIMESTAMP - CAST(SUBSTRING(reviews_date FROM '([0-9]+)') AS INTEGER) * INTERVAL '1 second'
                WHEN reviews_date ~ 'il y a [0-9]+ minute' THEN 
                    CURRENT_TIMESTAMP - CAST(SUBSTRING(reviews_date FROM '([0-9]+)') AS INTEGER) * INTERVAL '1 minute'
                WHEN reviews_date ~ 'il y a [0-9]+ heure' THEN 
                    CURRENT_TIMESTAMP - CAST(SUBSTRING(reviews_date FROM '([0-9]+)') AS INTEGER) * INTERVAL '1 hour'
                WHEN reviews_date ~ 'il y a [0-9]+ jour' THEN 
                    CURRENT_TIMESTAMP - CAST(SUBSTRING(reviews_date FROM '([0-9]+)') AS INTEGER) * INTERVAL '1 day'
                WHEN reviews_date ~ 'il y a [0-9]+ mois' THEN 
                    CURRENT_TIMESTAMP - CAST(SUBSTRING(reviews_date FROM '([0-9]+)') AS INTEGER) * INTERVAL '1 month'
                WHEN reviews_date ~ 'il y a [0-9]+ an' THEN 
                    CURRENT_TIMESTAMP - CAST(SUBSTRING(reviews_date FROM '([0-9]+)') AS INTEGER) * INTERVAL '1 year'
                ELSE NULL 
            END,
            'DD/MM/YYYY'  
        ) AS reviews_date,
        bank_name,
        reviews_text,
        row_num
    FROM deduplicated_reviews
),
cleaned_reviews AS (
    SELECT 
        id,
        city,
        branch_name,
        location,
        user_b,
        rating,
        reviews_date,
        bank_name,
        row_num,
        LOWER(REGEXP_REPLACE(reviews_text, '[^\w\s]', '', 'g')) AS reviews_text_cleaned
    FROM transformed_reviews
),
filtered_reviews AS (
    SELECT 
        id,
        city,
        branch_name,
        location,
        user_b,
        rating,
        reviews_date,
        bank_name,
        row_num,
        REGEXP_REPLACE(reviews_text_cleaned, '[0-9]', '', 'g') AS reviews_text_without_numbers,
        REGEXP_REPLACE(
            reviews_text_cleaned,
            '\y(' || (SELECT string_agg(word, '|') FROM stop_words) || ')\y', 
            '', 
            'gi'
        ) AS reviews_text_no_stopwords,
        TRIM(REGEXP_REPLACE(
            REGEXP_REPLACE(
                reviews_text_cleaned,
                '\y(' || (SELECT string_agg(word, '|') FROM stop_words) || ')\y', 
                '', 
                'gi'
            ), '\s+', ' ', 'g'
        )) AS final_reviews_text
    FROM cleaned_reviews
)
SELECT 
    id,
    -- Supprimer le mot "Banque" de la colonne city
    TRIM(REGEXP_REPLACE(city, 'Banque', '', 'gi')) AS city,
    branch_name || ' - ' || location AS branch_name, 
    location,
    user_b,
    rating,
    reviews_date,
    bank_name,
    final_reviews_text AS reviews_text
FROM filtered_reviews
WHERE row_num = 1
AND final_reviews_text IS NOT NULL  
AND final_reviews_text <> ''
AND reviews_text_without_numbers <> ''