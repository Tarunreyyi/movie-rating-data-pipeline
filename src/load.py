"""Transactional PostgreSQL loading with temporary staging tables, retries, and deduplication."""

from collections.abc import Callable
import logging
from pathlib import Path
import sys
import time

import pandas as pd
import psycopg2
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import (
    DisconnectionError as SQLAlchemyDisconnectionError,
    OperationalError as SQLAlchemyOperationalError,
    TimeoutError as SQLAlchemyTimeoutError,
)

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if __package__ in (None, "") and _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.config import DEFAULT_PIPELINE_CONFIG, setup_logging
from src.db_connection import get_engine
from src.observability import sanitize_error_message

logger = logging.getLogger(__name__)

MOVIE_DB_COLUMNS: list[str] = ["movie_id", "title", "genres"]
RATING_DB_COLUMNS: list[str] = ["user_id", "movie_id", "rating", "rating_timestamp"]

_PERMANENT_PG_PREFIXES = ("28", "3D", "42")
_TRANSIENT_PG_PREFIXES = ("08", "40")
_TRANSIENT_PG_CODES = {"53300", "57P01", "57P02", "57P03"}
_PERMANENT_OP_MARKERS = (
    "password authentication failed",
    "does not exist",
    "no pg_hba.conf entry",
    "syntax error",
)


def is_transient_db_error(exc: BaseException) -> bool:
    """Return True only for genuine transient database connectivity/pool failures."""
    if isinstance(exc, (SQLAlchemyDisconnectionError, SQLAlchemyTimeoutError)):
        return True

    if isinstance(exc, (SQLAlchemyOperationalError, psycopg2.OperationalError)):
        orig = getattr(exc, "orig", exc)
        pgcode = getattr(orig, "pgcode", None)
        if isinstance(pgcode, str):
            if pgcode in _TRANSIENT_PG_CODES or pgcode.startswith(_TRANSIENT_PG_PREFIXES):
                return True
            if pgcode.startswith(_PERMANENT_PG_PREFIXES):
                return False

        message_lower = str(exc).lower()
        if any(marker in message_lower for marker in _PERMANENT_OP_MARKERS):
            return False
        return True

    return False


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


def _execute_load_transaction(
    engine: Engine,
    movies: pd.DataFrame,
    ratings: pd.DataFrame,
    chunk_size: int,
) -> tuple[int, int, int, int]:
    """Execute one atomic staging + deduplicated insert transaction."""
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

    return movies_inserted, ratings_inserted, movies_count, ratings_count


def load_data(
    movies_df: pd.DataFrame,
    ratings_df: pd.DataFrame,
    db_engine: Engine | None = None,
    chunk_size: int = DEFAULT_PIPELINE_CONFIG.load_chunk_size,
    max_attempts: int = DEFAULT_PIPELINE_CONFIG.db_retry_max_attempts,
    base_delay_seconds: float = DEFAULT_PIPELINE_CONFIG.db_retry_base_delay_seconds,
    max_delay_seconds: float = DEFAULT_PIPELINE_CONFIG.db_retry_max_delay_seconds,
    sleep_fn: Callable[[float], None] = time.sleep,
    attempt_tracker: dict[str, int] | None = None,
) -> dict[str, int]:
    """Load transformed movies and ratings into PostgreSQL idempotently with transient retries."""
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1.")

    logger.info("Starting database loading...")

    movies, ratings = _prepare_load_frames(movies_df, ratings_df)
    engine = db_engine or get_engine()

    for attempt in range(1, max_attempts + 1):
        if attempt_tracker is not None:
            attempt_tracker["attempts"] = attempt

        try:
            movies_inserted, ratings_inserted, movies_count, ratings_count = (
                _execute_load_transaction(engine, movies, ratings, chunk_size)
            )
            movies_skipped = max(0, len(movies) - movies_inserted)
            ratings_skipped = max(0, len(ratings) - ratings_inserted)

            logger.info("Database loading completed successfully on attempt %s.", attempt)
            logger.info(
                "Movies — inserted: %s, skipped: %s, db total: %s",
                movies_inserted,
                movies_skipped,
                movies_count,
            )
            logger.info(
                "Ratings — inserted: %s, skipped: %s, db total: %s",
                ratings_inserted,
                ratings_skipped,
                ratings_count,
            )

            return {
                "movies_inserted": movies_inserted,
                "movies_skipped": movies_skipped,
                "ratings_inserted": ratings_inserted,
                "ratings_skipped": ratings_skipped,
                "total_movies": movies_count,
                "total_ratings": ratings_count,
                "load_attempts": attempt,
            }

        except Exception as exc:
            if is_transient_db_error(exc) and attempt < max_attempts:
                delay = min(
                    base_delay_seconds * (2 ** (attempt - 1)),
                    max_delay_seconds,
                )
                logger.warning(
                    "Database loading attempt %s/%s failed due to transient error (%s: %s). "
                    "Transaction rolled back; retrying in %.2fs...",
                    attempt,
                    max_attempts,
                    type(exc).__name__,
                    sanitize_error_message(str(exc)),
                    delay,
                )
                sleep_fn(delay)
                continue

            logger.exception(
                "Database loading failed on attempt %s/%s (%s). Transaction rolled back.",
                attempt,
                max_attempts,
                type(exc).__name__,
            )
            raise

    raise RuntimeError("Unexpected retry loop termination.")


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
