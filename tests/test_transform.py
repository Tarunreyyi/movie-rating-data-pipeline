"""Tests for movie and rating transformation and cleaning rules."""

import pandas as pd
import pytest

from src.extract import extract_data
from src.transform import transform_data, transform_movies, transform_ratings


def test_transform_movies_handles_missing_and_whitespace() -> None:
    """Missing IDs/titles are dropped; whitespace is trimmed; missing genres default."""
    raw = pd.DataFrame(
        {
            "movieId": [1, None, 2, 3, 4],
            "title": ["  Toy Story (1995)  ", "No ID", None, "   ", "Heat (1995)"],
            "genres": [" Animation|Comedy ", "Drama", "Action", "Comedy", None],
        }
    )

    cleaned = transform_movies(raw)
    assert list(cleaned["movieId"]) == [1, 4]
    assert list(cleaned["title"]) == ["Toy Story (1995)", "Heat (1995)"]
    assert list(cleaned["genres"]) == ["Animation|Comedy", "(no genres listed)"]
    assert cleaned["movieId"].dtype == "int64"


def test_transform_movies_removes_invalid_and_duplicate_ids() -> None:
    """Negative, zero, fractional, non-numeric, and duplicate movieIds are removed."""
    raw = pd.DataFrame(
        {
            "movieId": [10, 10, 0, -3, 2.5, "not_a_number", "20"],
            "title": ["First", "Duplicate", "Zero", "Negative", "Float", "Text", "StringNum"],
            "genres": ["Drama"] * 7,
        }
    )

    cleaned = transform_movies(raw)
    assert list(cleaned["movieId"]) == [10, 20]
    assert list(cleaned["title"]) == ["First", "StringNum"]


def test_transform_ratings_handles_missing_and_duplicates() -> None:
    """Missing fields, non-numeric entries, and exact duplicate rows are removed."""
    raw = pd.DataFrame(
        {
            "userId": [1, 1, None, 2, "bad"],
            "movieId": [1, 1, 1, 1, 1],
            "rating": [4.0, 4.0, 3.0, None, 4.0],
            "timestamp": [1000, 1000, 1000, 1000, 1000],
        }
    )

    cleaned = transform_ratings(raw, valid_movie_ids={1})
    assert len(cleaned) == 1
    assert int(cleaned.iloc[0]["userId"]) == 1


@pytest.mark.parametrize("bad_rating", [0.0, 0.4, -2.0, 5.1, 6.0, "five"])
def test_transform_ratings_rejects_out_of_range_ratings(bad_rating: object) -> None:
    """Ratings outside [0.5, 5.0] or non-numeric are filtered out."""
    raw = pd.DataFrame(
        {
            "userId": [1, 2, 3],
            "movieId": [1, 1, 1],
            "rating": [0.5, 5.0, bad_rating],
            "timestamp": [1000, 1001, 1002],
        }
    )

    cleaned = transform_ratings(raw, valid_movie_ids={1})
    assert list(cleaned["userId"]) == [1, 2]
    assert list(cleaned["rating"]) == [0.5, 5.0]


@pytest.mark.parametrize("bad_timestamp", [0, -100, 123.45, "invalid_ts"])
def test_transform_ratings_rejects_invalid_timestamps(bad_timestamp: object) -> None:
    """Zero, negative, fractional, and non-numeric timestamps are filtered out."""
    raw = pd.DataFrame(
        {
            "userId": [1, 2],
            "movieId": [1, 1],
            "rating": [4.0, 4.0],
            "timestamp": [964982703, bad_timestamp],
        }
    )

    cleaned = transform_ratings(raw, valid_movie_ids={1})
    assert list(cleaned["userId"]) == [1]
    assert cleaned["timestamp"].dtype == "int64"


def test_transform_ratings_rejects_invalid_ids_and_orphans() -> None:
    """Invalid user/movie IDs and orphan movieIds not in movies table are removed."""
    movies = pd.DataFrame(
        {
            "movieId": [1, 2],
            "title": ["Valid Movie", "   "],  # movie 2 has empty title -> dropped
            "genres": ["Drama", "Comedy"],
        }
    )
    ratings = pd.DataFrame(
        {
            "userId": [1, 0, -1, 1.5, 2, 3],
            "movieId": [1, 1, 1, 1, 2, 999],
            "rating": [4.0] * 6,
            "timestamp": [1000] * 6,
        }
    )

    clean_movies, clean_ratings = transform_data(movies, ratings)
    assert list(clean_movies["movieId"]) == [1]
    assert len(clean_ratings) == 1
    assert int(clean_ratings.iloc[0]["userId"]) == 1
    assert int(clean_ratings.iloc[0]["movieId"]) == 1


def test_transform_missing_required_columns_raises() -> None:
    """Missing expected columns raise ValueError with clear missing column details."""
    bad_movies = pd.DataFrame({"movieId": [1], "title": ["Only Title"]})
    valid_ratings = pd.DataFrame(
        {"userId": [1], "movieId": [1], "rating": [4.0], "timestamp": [1000]}
    )

    with pytest.raises(ValueError, match="genres"):
        transform_data(bad_movies, valid_ratings)

    valid_movies = pd.DataFrame({"movieId": [1], "title": ["A"], "genres": ["Drama"]})
    bad_ratings = pd.DataFrame({"userId": [1], "movieId": [1], "rating": [4.0]})

    with pytest.raises(ValueError, match="timestamp"):
        transform_data(valid_movies, bad_ratings)


def test_transform_empty_dataframes_returns_empty_typed_frames() -> None:
    """Empty DataFrames with valid columns return empty DataFrames cleanly."""
    empty_movies = pd.DataFrame(columns=["movieId", "title", "genres"])
    empty_ratings = pd.DataFrame(columns=["userId", "movieId", "rating", "timestamp"])

    clean_movies, clean_ratings = transform_data(empty_movies, empty_ratings)
    assert clean_movies.empty
    assert clean_ratings.empty
    assert clean_movies["movieId"].dtype == "int64"
    assert clean_ratings["userId"].dtype == "int64"
    assert clean_ratings["movieId"].dtype == "int64"
    assert clean_ratings["timestamp"].dtype == "int64"


def test_transform_does_not_mutate_inputs(
    sample_movies_df: pd.DataFrame,
    sample_ratings_df: pd.DataFrame,
) -> None:
    """Input DataFrames remain unmodified after transform_data."""
    dirty_movies = sample_movies_df.copy()
    dirty_movies.loc[0, "title"] = "  Toy Story (1995)  "
    movies_before = dirty_movies.copy(deep=True)
    ratings_before = sample_ratings_df.copy(deep=True)

    transform_data(dirty_movies, sample_ratings_df)

    pd.testing.assert_frame_equal(dirty_movies, movies_before)
    pd.testing.assert_frame_equal(sample_ratings_df, ratings_before)


def test_transform_real_movielens_dataset_preserves_valid_records() -> None:
    """All 9,742 movies and 100,836 ratings in MovieLens Small pass validation."""
    raw_movies, raw_ratings = extract_data()
    clean_movies, clean_ratings = transform_data(raw_movies, raw_ratings)
    assert len(clean_movies) == 9742
    assert len(clean_ratings) == 100836
