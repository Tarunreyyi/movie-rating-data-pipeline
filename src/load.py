
import logging

import pandas as pd
from sqlalchemy import text

from db_connection import engine

logger = logging.getLogger(__name__)


def load_data(movies_df, ratings_df):
    """Load transformed movies and ratings into PostgreSQL."""

    logger.info("Starting database loading...")

    # Map MovieLens column names to PostgreSQL column names
    movies = movies_df.rename(
        columns={"movieId": "movie_id"}
    ).copy()

    ratings = ratings_df.rename(
        columns={
            "userId": "user_id",
            "movieId": "movie_id",
            "timestamp": "rating_timestamp"
        }
    ).copy()

    # Validate expected columns
    movie_columns = ["movie_id", "title", "genres"]
    rating_columns = [
        "user_id",
        "movie_id",
        "rating",
        "rating_timestamp"
    ]

    if not all(column in movies.columns for column in movie_columns):
        raise ValueError("Movies DataFrame has unexpected columns.")

    if not all(column in ratings.columns for column in rating_columns):
        raise ValueError("Ratings DataFrame has unexpected columns.")

    movies = movies[movie_columns]
    ratings = ratings[rating_columns]

    try:
        # One transaction for the complete loading operation
        with engine.begin() as connection:

            logger.info("Creating temporary staging tables...")

            # Temporary movies table
            connection.execute(text("""
                CREATE TEMP TABLE staging_movies (
                    movie_id INTEGER,
                    title TEXT,
                    genres TEXT
                ) ON COMMIT DROP;
            """))

            # Temporary ratings table
            connection.execute(text("""
                CREATE TEMP TABLE staging_ratings (
                    user_id INTEGER,
                    movie_id INTEGER,
                    rating NUMERIC(2,1),
                    rating_timestamp BIGINT
                ) ON COMMIT DROP;
            """))

            # Batch load movies into staging table
            logger.info("Loading movies into staging table...")

            movies.to_sql(
                name="staging_movies",
                con=connection,
                if_exists="append",
                index=False,
                chunksize=1000,
                method="multi"
            )

            # Batch load ratings into staging table
            logger.info("Loading ratings into staging table...")

            ratings.to_sql(
                name="staging_ratings",
                con=connection,
                if_exists="append",
                index=False,
                chunksize=1000,
                method="multi"
            )

            logger.info("Loading movies into permanent table...")

            # Insert movies without duplicating existing movie IDs
            movie_result = connection.execute(text("""
                INSERT INTO movies (movie_id, title, genres)
                SELECT DISTINCT movie_id, title, genres
                FROM staging_movies
                ON CONFLICT (movie_id) DO NOTHING;
            """))

            movies_inserted = movie_result.rowcount

            logger.info(
                "Movies inserted: %s",
                movies_inserted
            )

            logger.info("Loading ratings into permanent table...")

            # Insert ratings only when the exact record does not exist
            rating_result = connection.execute(text("""
                INSERT INTO ratings (
                    user_id,
                    movie_id,
                    rating,
                    rating_timestamp
                )
                SELECT DISTINCT
                    s.user_id,
                    s.movie_id,
                    s.rating,
                    s.rating_timestamp
                FROM staging_ratings s
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM ratings r
                    WHERE r.user_id = s.user_id
                      AND r.movie_id = s.movie_id
                      AND r.rating = s.rating
                      AND r.rating_timestamp = s.rating_timestamp
                );
            """))

            ratings_inserted = rating_result.rowcount

            logger.info(
                "Ratings inserted: %s",
                ratings_inserted
            )

            # Verify permanent table counts
            movies_count = connection.execute(
                text("SELECT COUNT(*) FROM movies")
            ).scalar_one()

            ratings_count = connection.execute(
                text("SELECT COUNT(*) FROM ratings")
            ).scalar_one()

        # Transaction has committed successfully here

        logger.info("Database loading completed successfully.")

        print("\n--- DATABASE LOADING SUMMARY ---")
        print(f"Movies inserted: {movies_inserted}")
        print(f"Ratings inserted: {ratings_inserted}")
        print(f"Total movies in database: {movies_count}")
        print(f"Total ratings in database: {ratings_count}")

        return {
            "movies_inserted": movies_inserted,
            "ratings_inserted": ratings_inserted,
            "total_movies": movies_count,
            "total_ratings": ratings_count
        }

    except Exception:
        logger.exception("Database loading failed. Transaction rolled back.")
        raise


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s"
    )

    from extract import extract_data
    from transform import transform_data

    movies_df, ratings_df = extract_data()

    movies_df, ratings_df = transform_data(
        movies_df,
        ratings_df
    )

    load_data(movies_df, ratings_df)
