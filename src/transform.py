
import logging
import pandas as pd

logger = logging.getLogger(__name__)


def transform_data(movies_df, ratings_df):
    """Clean and validate movie and rating datasets."""

    logger.info("Starting data transformation...")

    # Keep track of original record counts
    original_movies_count = len(movies_df)
    original_ratings_count = len(ratings_df)

    # Work on copies to preserve extracted data
    movies = movies_df.copy()
    ratings = ratings_df.copy()

    # ------------------------------------------------
    # 1. TRANSFORM MOVIES
    # ------------------------------------------------

    logger.info("Transforming movies dataset...")

    # Remove records with missing required columns
    missing_movie_id = movies["movieId"].isna().sum()
    missing_title = movies["title"].isna().sum()

    movies = movies.dropna(subset=["movieId", "title"])

    # Clean unnecessary whitespace
    movies["title"] = movies["title"].astype(str).str.strip()
    movies["genres"] = movies["genres"].fillna("(no genres listed)")
    movies["genres"] = movies["genres"].astype(str).str.strip()

    # Remove empty titles
    empty_titles = (movies["title"] == "").sum()
    movies = movies[movies["title"] != ""]

    # Remove duplicate movie IDs
    duplicate_movies = movies.duplicated(subset=["movieId"]).sum()
    movies = movies.drop_duplicates(subset=["movieId"], keep="first")

    # Validate movie IDs
    invalid_movie_ids = (
        (movies["movieId"] <= 0) |
        (movies["movieId"] % 1 != 0)
    ).sum()

    movies = movies[
        (movies["movieId"] > 0) &
        (movies["movieId"] % 1 == 0)
    ]

    movies["movieId"] = movies["movieId"].astype("int64")

    logger.info(
        "Movies removed: missing IDs=%s, missing titles=%s, "
        "empty titles=%s, duplicate IDs=%s, invalid IDs=%s",
        missing_movie_id,
        missing_title,
        empty_titles,
        duplicate_movies,
        invalid_movie_ids
    )

    # ------------------------------------------------
    # 2. TRANSFORM RATINGS
    # ------------------------------------------------

    logger.info("Transforming ratings dataset...")

    # Remove records with missing required values
    required_columns = [
        "userId",
        "movieId",
        "rating",
        "timestamp"
    ]

    missing_ratings = ratings[required_columns].isna().any(axis=1).sum()
    ratings = ratings.dropna(subset=required_columns)

    # Convert numeric fields safely
    for column in ["userId", "movieId", "rating", "timestamp"]:
        ratings[column] = pd.to_numeric(
            ratings[column],
            errors="coerce"
        )

    # Remove values that could not be converted
    conversion_errors = ratings[required_columns].isna().any(axis=1).sum()
    ratings = ratings.dropna(subset=required_columns)

    # Validate IDs
    invalid_ids = (
        (ratings["userId"] <= 0) |
        (ratings["movieId"] <= 0) |
        (ratings["userId"] % 1 != 0) |
        (ratings["movieId"] % 1 != 0)
    ).sum()

    ratings = ratings[
        (ratings["userId"] > 0) &
        (ratings["movieId"] > 0) &
        (ratings["userId"] % 1 == 0) &
        (ratings["movieId"] % 1 == 0)
    ]

    # Validate rating range
    invalid_ratings = (
        (ratings["rating"] < 0.5) |
        (ratings["rating"] > 5.0)
    ).sum()

    ratings = ratings[
        (ratings["rating"] >= 0.5) &
        (ratings["rating"] <= 5.0)
    ]

    # Validate timestamps are integers
    invalid_timestamps = (
        (ratings["timestamp"] % 1 != 0)
    ).sum()

    ratings = ratings[
        ratings["timestamp"] % 1 == 0
    ]

    # Remove duplicate rating records
    duplicate_ratings = ratings.duplicated().sum()
    ratings = ratings.drop_duplicates()

    # Convert IDs and timestamps to integer types
    ratings["userId"] = ratings["userId"].astype("int64")
    ratings["movieId"] = ratings["movieId"].astype("int64")
    ratings["timestamp"] = ratings["timestamp"].astype("int64")

    # Keep only ratings referencing existing movies
    valid_movie_ids = set(movies["movieId"])

    orphan_ratings = (
        ~ratings["movieId"].isin(valid_movie_ids)
    ).sum()

    ratings = ratings[
        ratings["movieId"].isin(valid_movie_ids)
    ]

    # ------------------------------------------------
    # 3. FINAL VALIDATION SUMMARY
    # ------------------------------------------------

    removed_movies = original_movies_count - len(movies)
    removed_ratings = original_ratings_count - len(ratings)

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
        orphan_ratings
    )

    logger.info("Movies before transformation: %s", original_movies_count)
    logger.info("Movies after transformation: %s", len(movies))
    logger.info("Ratings before transformation: %s", original_ratings_count)
    logger.info("Ratings after transformation: %s", len(ratings))

    print("\n--- TRANSFORMATION SUMMARY ---")
    print(f"Movies before: {original_movies_count}")
    print(f"Movies after: {len(movies)}")
    print(f"Movies removed: {removed_movies}")
    print()
    print(f"Ratings before: {original_ratings_count}")
    print(f"Ratings after: {len(ratings)}")
    print(f"Ratings removed: {removed_ratings}")
    print()
    print("Transformation completed successfully.")

    return movies, ratings


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s"
    )

    from extract import extract_data

    movies_df, ratings_df = extract_data()

    transform_data(movies_df, ratings_df)
