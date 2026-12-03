"""Data cleaning and validation transformations for movies and ratings."""

import logging
from pathlib import Path
import sys

import pandas as pd

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if __package__ in (None, "") and _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.config import DEFAULT_PIPELINE_CONFIG, PipelineConfig, setup_logging

logger = logging.getLogger(__name__)

REQUIRED_MOVIE_COLUMNS: tuple[str, ...] = ("movieId", "title", "genres")
REQUIRED_RATING_COLUMNS: tuple[str, ...] = ("userId", "movieId", "rating", "timestamp")


def validate_required_columns(
    dataframe: pd.DataFrame,
    required_columns: tuple[str, ...],
    dataset_name: str,
) -> None:
    """Ensure a DataFrame contains all expected source columns."""
    missing = [col for col in required_columns if col not in dataframe.columns]
    if missing:
        raise ValueError(
            f"{dataset_name} DataFrame is missing required columns: {', '.join(missing)}"
        )


def transform_movies(
    movies_df: pd.DataFrame,
    default_genres: str = DEFAULT_PIPELINE_CONFIG.default_genres,
) -> pd.DataFrame:
    """Clean and validate the movies dataset."""
    validate_required_columns(movies_df, REQUIRED_MOVIE_COLUMNS, "Movies")
    logger.info("Transforming movies dataset...")

    movies = movies_df.copy()

    missing_movie_id = int(movies["movieId"].isna().sum())
    missing_title = int(movies["title"].isna().sum())
    movies = movies.dropna(subset=["movieId", "title"])

    movies["movieId"] = pd.to_numeric(movies["movieId"], errors="coerce")
    conversion_errors = int(movies["movieId"].isna().sum())
    movies = movies.dropna(subset=["movieId"])

    movies["title"] = movies["title"].astype(str).str.strip()
    movies["genres"] = movies["genres"].fillna(default_genres).astype(str).str.strip()

    empty_titles = int((movies["title"] == "").sum())
    movies = movies[movies["title"] != ""]

    invalid_id_mask = (movies["movieId"] <= 0) | (movies["movieId"] % 1 != 0)
    invalid_movie_ids = int(invalid_id_mask.sum())
    movies = movies[~invalid_id_mask]

    movies["movieId"] = movies["movieId"].astype("int64")

    duplicate_movies = int(movies.duplicated(subset=["movieId"]).sum())
    movies = movies.drop_duplicates(subset=["movieId"], keep="first")

    logger.info(
        "Movies removed: missing IDs=%s, missing titles=%s, conversion errors=%s, "
        "empty titles=%s, invalid IDs=%s, duplicate IDs=%s",
        missing_movie_id,
        missing_title,
        conversion_errors,
        empty_titles,
        invalid_movie_ids,
        duplicate_movies,
    )
    return movies


def transform_ratings(
    ratings_df: pd.DataFrame,
    valid_movie_ids: set[int],
    min_rating: float = DEFAULT_PIPELINE_CONFIG.min_rating,
    max_rating: float = DEFAULT_PIPELINE_CONFIG.max_rating,
) -> pd.DataFrame:
    """Clean, validate, and enforce movie referential integrity on ratings."""
    validate_required_columns(ratings_df, REQUIRED_RATING_COLUMNS, "Ratings")
    logger.info("Transforming ratings dataset...")

    ratings = ratings_df.copy()
    required_cols = list(REQUIRED_RATING_COLUMNS)

    missing_ratings = int(ratings[required_cols].isna().any(axis=1).sum())
    ratings = ratings.dropna(subset=required_cols)

    for column in required_cols:
        ratings[column] = pd.to_numeric(ratings[column], errors="coerce")

    conversion_errors = int(ratings[required_cols].isna().any(axis=1).sum())
    ratings = ratings.dropna(subset=required_cols)

    invalid_id_mask = (
        (ratings["userId"] <= 0)
        | (ratings["movieId"] <= 0)
        | (ratings["userId"] % 1 != 0)
        | (ratings["movieId"] % 1 != 0)
    )
    invalid_ids = int(invalid_id_mask.sum())
    ratings = ratings[~invalid_id_mask]

    invalid_rating_mask = (ratings["rating"] < min_rating) | (ratings["rating"] > max_rating)
    invalid_ratings = int(invalid_rating_mask.sum())
    ratings = ratings[~invalid_rating_mask]

    invalid_timestamp_mask = (ratings["timestamp"] <= 0) | (ratings["timestamp"] % 1 != 0)
    invalid_timestamps = int(invalid_timestamp_mask.sum())
    ratings = ratings[~invalid_timestamp_mask]

    duplicate_ratings = int(ratings.duplicated().sum())
    ratings = ratings.drop_duplicates()

    ratings["userId"] = ratings["userId"].astype("int64")
    ratings["movieId"] = ratings["movieId"].astype("int64")
    ratings["timestamp"] = ratings["timestamp"].astype("int64")

    orphan_mask = ~ratings["movieId"].isin(valid_movie_ids)
    orphan_ratings = int(orphan_mask.sum())
    ratings = ratings[~orphan_mask]

    logger.info(
        "Rating removal details: missing=%s, conversion errors=%s, "
        "invalid IDs=%s, invalid ratings=%s, invalid timestamps=%s, "
        "duplicates=%s, orphan movie IDs=%s",
        missing_ratings,
        conversion_errors,
        invalid_ids,
        invalid_ratings,
        invalid_timestamps,
        duplicate_ratings,
        orphan_ratings,
    )
    return ratings


def transform_data(
    movies_df: pd.DataFrame,
    ratings_df: pd.DataFrame,
    config: PipelineConfig = DEFAULT_PIPELINE_CONFIG,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Clean and validate movie and rating datasets."""
    logger.info("Starting data transformation...")

    original_movies_count = len(movies_df)
    original_ratings_count = len(ratings_df)

    movies = transform_movies(movies_df, default_genres=config.default_genres)
    valid_movie_ids = set(movies["movieId"])
    ratings = transform_ratings(
        ratings_df,
        valid_movie_ids=valid_movie_ids,
        min_rating=config.min_rating,
        max_rating=config.max_rating,
    )

    logger.info("Movies before transformation: %s", original_movies_count)
    logger.info("Movies after transformation: %s", len(movies))
    logger.info("Movies removed: %s", original_movies_count - len(movies))
    logger.info("Ratings before transformation: %s", original_ratings_count)
    logger.info("Ratings after transformation: %s", len(ratings))
    logger.info("Ratings removed: %s", original_ratings_count - len(ratings))
    logger.info("Data transformation completed successfully.")

    return movies, ratings


if __name__ == "__main__":
    setup_logging()
    from src.extract import extract_data

    extracted_movies, extracted_ratings = extract_data()
    transform_data(extracted_movies, extracted_ratings)
