CREATE TABLE IF NOT EXISTS movies (
    movie_id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    genres TEXT
);
CREATE TABLE IF NOT EXISTS ratings (
    user_id INTEGER NOT NULL,
    movie_id INTEGER NOT NULL,
    rating NUMERIC(2, 1) NOT NULL,
    rating_timestamp BIGINT NOT NULL,
    FOREIGN KEY (movie_id) REFERENCES movies(movie_id)
);