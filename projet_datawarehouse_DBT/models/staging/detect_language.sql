WITH language_detection AS (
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
        -- Utilisation de la fonction Python définie pour détecter la langue
        detect_language(reviews_text) AS language
    FROM stg_reviews
)
SELECT * 
FROM language_detection
WHERE language NOT IN ('unknown', 'vi') -- Exclure les avis en langue 'unknown' et 'vi' (vietnamien)
