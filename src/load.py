"""Transactional PostgreSQL loading with temporary staging tables and deduplication."""

import logging
from pathlib import Path
import sys

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if __package__ in (None, "") and _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.config import DEFAULT_PIPELINE_CONFIG, setup_logging
from src.db_connection import get_engine

logger = logging.getLogger(__name__)

MOVIE_DB_COLUMNS: list[str] = ["movie_id", "title", "genres"]
RATING_DB_COLUMNS: list[str] = ["user_id", "movie_id", "rating", "rating_timestamp"]


def _prepare_load_frames(
    movies_df: pd.DataFrame,
    ratings_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Rename DataFrames to match PostgreSQL columns and validate column presence."""
    movies = movies_df.rename(columns={"movieId": "movie_id"}).copy()
    ratings = ratings_df.rename(
        columns={
            "userId": "user_id",
            "movieId": "movie_id",
            "timestamp": "rating_timestamp",
        }
    ).copy()

    if not all(column in movies.columns for column in MOVIE_DB_COLUMNS):
        raise ValueError("Movies DataFrame has unexpected columns.")

    if not all(column in ratings.columns for column in RATING_DB_COLUMNS):
        raise ValueError("Ratings DataFrame has unexpected columns.")

    return movies[MOVIE_DB_COLUMNS], ratings[RATING_DB_COLUMNS]


def load_data(
    movies_df: pd.DataFrame,
    ratings_df: pd.DataFrame,
    db_engine: Engine | None = None,
    chunk_size: int = DEFAULT_PIPELINE_CONFIG.load_chunk_size,
) -> dict[str, int]:
    """Load transformed movies and ratings into PostgreSQL idempotently."""
    logger.info("Starting database loading...")

    movies, ratings = _prepare_load_frames(movies_df, ratings_df)
    engine = db_engine or get_engine()

    try:
        with engine.begin() as connection:
            logger.info("Creating temporary staging tables...")

            connection.execute(text("""
                CREATE TEMP TABLE staging_movies (
                    movie_id INTEGER,
                    title TEXT,
                    genres TEXT
                ) ON COMMIT DROP;
            """))

            connection.execute(text("""
                CREATE TEMP TABLE staging_ratings (
                    user_id INTEGER,
                    movie_id INTEGER,
                    rating NUMERIC(2,1),
                    rating_timestamp BIGINT
                ) ON COMMIT DROP;
            """))

            logger.info("Loading movies into staging table...")
            if not movies.empty:
                movies.to_sql(
                    name="staging_movies",
                    con=connection,
                    if_exists="append",
                    index=False,
                    chunksize=chunk_size,
                    method="multi",
                )

            logger.info("Loading ratings into staging table...")
            if not ratings.empty:
                ratings.to_sql(
                    name="staging_ratings",
                    con=connection,
                    if_exists="append",
                    index=False,
                    chunksize=chunk_size,
                    method="multi",
                )

            logger.info("Loading movies into permanent table...")
            movie_result = connection.execute(text("""
                INSERT INTO movies (movie_id, title, genres)
                SELECT DISTINCT movie_id, title, genres
                FROM staging_movies
                ON CONFLICT (movie_id) DO NOTHING;
            """))
            movies_inserted = int(movie_result.rowcount or 0)
            logger.info("Movies inserted: %s", movies_inserted)

            logger.info("Loading ratings into permanent table...")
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
            ratings_inserted = int(rating_result.rowcount or 0)
            logger.info("Ratings inserted: %s", ratings_inserted)

            movies_count = int(
                connection.execute(text("SELECT COUNT(*) FROM movies")).scalar_one()
            )
            ratings_count = int(
                connection.execute(text("SELECT COUNT(*) FROM ratings")).scalar_one()
            )

        logger.info("Database loading completed successfully.")
        logger.info(
            "Database totals — movies: %s, ratings: %s",
            movies_count,
            ratings_count,
        )

        return {
            "movies_inserted": movies_inserted,
            "ratings_inserted": ratings_inserted,
            "total_movies": movies_count,
            "total_ratings": ratings_count,
        }

    except Exception:
        logger.exception("Database loading failed. Transaction rolled back.")
        raise


if __name__ == "__main__":
    setup_logging()
    from src.extract import extract_data
    from src.transform import transform_data

    extracted_movies, extracted_ratings = extract_data()
    cleaned_movies, cleaned_ratings = transform_data(
        extracted_movies,
        extracted_ratings,
    )
    load_data(cleaned_movies, cleaned_ratings)
