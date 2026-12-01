-- ============================================
-- MOVIE RATING DATA PIPELINE
-- SQL ANALYTICS
-- ============================================
-- 1. TOP 10 HIGHEST-RATED MOVIES
-- Minimum requirement: 50 ratings
SELECT m.movie_id,
    m.title,
    ROUND(AVG(r.rating), 2) AS average_rating,
    COUNT(r.rating) AS total_ratings
FROM movies m
    JOIN ratings r ON m.movie_id = r.movie_id
GROUP BY m.movie_id,
    m.title
HAVING COUNT(r.rating) >= 50
ORDER BY average_rating DESC,
    total_ratings DESC
LIMIT 10;
-- 2. MOST RATED MOVIES
SELECT m.movie_id,
    m.title,
    COUNT(r.rating) AS total_ratings
FROM movies m
    JOIN ratings r ON m.movie_id = r.movie_id
GROUP BY m.movie_id,
    m.title
ORDER BY total_ratings DESC
LIMIT 10;
-- 3. AVERAGE RATING BY GENRE
SELECT genre,
    ROUND(AVG(r.rating), 2) AS average_rating,
    COUNT(r.rating) AS total_ratings
FROM movies m
    JOIN ratings r ON m.movie_id = r.movie_id
    CROSS JOIN LATERAL UNNEST(STRING_TO_ARRAY(m.genres, '|')) AS genre
WHERE genre <> '(no genres listed)'
GROUP BY genre
ORDER BY average_rating DESC;
-- 4. TOTAL RATINGS PER USER
SELECT user_id,
    COUNT(*) AS total_ratings
FROM ratings
GROUP BY user_id
ORDER BY total_ratings DESC;
-- 5. OVERALL AVERAGE MOVIE RATING
SELECT ROUND(AVG(rating), 2) AS overall_average_rating,
    COUNT(*) AS total_ratings
FROM ratings;
-- 6. TOP 10 MOST ACTIVE USERS
SELECT user_id,
    COUNT(*) AS total_ratings,
    ROUND(AVG(rating), 2) AS average_rating_given
FROM ratings
GROUP BY user_id
ORDER BY total_ratings DESC,
    user_id ASC
LIMIT 10;