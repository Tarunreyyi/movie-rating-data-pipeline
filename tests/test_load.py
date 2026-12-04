"""Tests for database loading, transaction handling, DDL helper, and idempotent reruns."""

from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from src.create_tables import create_tables
from src.load import _prepare_load_frames, load_data


def _build_stateful_load_engine() -> MagicMock:
    """Create a mocked SQLAlchemy Engine that tracks inserted movies/ratings across runs."""
    stored_movies: dict[int, tuple[int, str, str]] = {}
    stored_ratings: set[tuple[int, int, float, int]] = set()
    staged_movies: list[tuple[int, str, str]] = []
    staged_ratings: list[tuple[int, int, float, int]] = []

    class FakeConn:
        def execute(self, statement: object, *args: object, **kwargs: object) -> MagicMock:
            sql = str(statement)
            result = MagicMock()

            if "CREATE TEMP TABLE staging_movies" in sql:
                staged_movies.clear()
                return result
            if "CREATE TEMP TABLE staging_ratings" in sql:
                staged_ratings.clear()
                return result
            if "INSERT INTO movies" in sql:
                inserted = 0
                for movie_id, title, genres in staged_movies:
                    if movie_id not in stored_movies:
                        stored_movies[movie_id] = (movie_id, title, genres)
                        inserted += 1
                result.rowcount = inserted
                return result
            if "INSERT INTO ratings" in sql:
                inserted = 0
                for row in staged_ratings:
                    if row not in stored_ratings:
                        stored_ratings.add(row)
                        inserted += 1
                result.rowcount = inserted
                return result
            if "SELECT COUNT(*) FROM movies" in sql:
                result.scalar_one.return_value = len(stored_movies)
                return result
            if "SELECT COUNT(*) FROM ratings" in sql:
                result.scalar_one.return_value = len(stored_ratings)
                return result
            raise AssertionError(f"Unexpected SQL executed: {sql}")

        def stage_frame(self, name: str, frame: pd.DataFrame) -> None:
            if name == "staging_movies":
                for row in frame.itertuples(index=False):
                    staged_movies.append((int(row.movie_id), str(row.title), str(row.genres)))
            elif name == "staging_ratings":
                for row in frame.itertuples(index=False):
                    staged_ratings.append(
                        (int(row.user_id), int(row.movie_id), float(row.rating), int(row.rating_timestamp))
                    )

    fake_conn = FakeConn()
    engine = MagicMock()

    @contextmanager
    def _fake_begin():
        yield fake_conn

    engine.begin.side_effect = _fake_begin
    return engine


def test_prepare_load_frames_renames_and_validates(
    sample_movies_df: pd.DataFrame,
    sample_ratings_df: pd.DataFrame,
) -> None:
    """_prepare_load_frames maps column names and rejects missing columns."""
    movies, ratings = _prepare_load_frames(sample_movies_df, sample_ratings_df)
    assert list(movies.columns) == ["movie_id", "title", "genres"]
    assert list(ratings.columns) == ["user_id", "movie_id", "rating", "rating_timestamp"]

    with pytest.raises(ValueError, match="Movies DataFrame"):
        _prepare_load_frames(sample_movies_df.drop(columns=["title"]), sample_ratings_df)

    with pytest.raises(ValueError, match="Ratings DataFrame"):
        _prepare_load_frames(sample_movies_df, sample_ratings_df.drop(columns=["rating"]))


def test_load_data_executes_staging_and_deduplication_sql(
    mock_db_engine: tuple[MagicMock, MagicMock],
    sample_movies_df: pd.DataFrame,
    sample_ratings_df: pd.DataFrame,
) -> None:
    """load_data creates temp staging tables and runs idempotent INSERT statements."""
    engine, conn = mock_db_engine
    movie_insert = MagicMock(rowcount=3)
    rating_insert = MagicMock(rowcount=3)
    movie_total = MagicMock()
    movie_total.scalar_one.return_value = 3
    rating_total = MagicMock()
    rating_total.scalar_one.return_value = 3

    conn.execute.side_effect = [
        MagicMock(),
        MagicMock(),
        movie_insert,
        rating_insert,
        movie_total,
        rating_total,
    ]

    with patch.object(pd.DataFrame, "to_sql") as mock_to_sql:
        summary = load_data(
            sample_movies_df,
            sample_ratings_df,
            db_engine=engine,
            chunk_size=500,
        )

    assert summary == {
        "movies_inserted": 3,
        "movies_skipped": 0,
        "ratings_inserted": 3,
        "ratings_skipped": 0,
        "total_movies": 3,
        "total_ratings": 3,
        "load_attempts": 1,
    }
    assert mock_to_sql.call_count == 2
    assert mock_to_sql.call_args_list[0].kwargs["name"] == "staging_movies"
    assert mock_to_sql.call_args_list[0].kwargs["chunksize"] == 500
    assert mock_to_sql.call_args_list[0].kwargs["method"] == "multi"
    assert mock_to_sql.call_args_list[1].kwargs["name"] == "staging_ratings"

    executed_sql = [str(call.args[0]) for call in conn.execute.call_args_list]
    assert "CREATE TEMP TABLE staging_movies" in executed_sql[0]
    assert "ON COMMIT DROP" in executed_sql[0]
    assert "CREATE TEMP TABLE staging_ratings" in executed_sql[1]
    assert "ON CONFLICT (movie_id) DO NOTHING" in executed_sql[2]
    assert "WHERE NOT EXISTS" in executed_sql[3]


def test_load_data_empty_dataframes_skips_to_sql(
    mock_db_engine: tuple[MagicMock, MagicMock],
) -> None:
    """Empty DataFrames with valid schemas skip batch to_sql and insert 0 rows."""
    engine, conn = mock_db_engine
    movie_insert = MagicMock(rowcount=0)
    rating_insert = MagicMock(rowcount=0)
    movie_total = MagicMock()
    movie_total.scalar_one.return_value = 0
    rating_total = MagicMock()
    rating_total.scalar_one.return_value = 0

    conn.execute.side_effect = [
        MagicMock(),
        MagicMock(),
        movie_insert,
        rating_insert,
        movie_total,
        rating_total,
    ]

    empty_movies = pd.DataFrame(columns=["movieId", "title", "genres"])
    empty_ratings = pd.DataFrame(columns=["userId", "movieId", "rating", "timestamp"])

    with patch.object(pd.DataFrame, "to_sql") as mock_to_sql:
        summary = load_data(empty_movies, empty_ratings, db_engine=engine)

    mock_to_sql.assert_not_called()
    assert summary == {
        "movies_inserted": 0,
        "movies_skipped": 0,
        "ratings_inserted": 0,
        "ratings_skipped": 0,
        "total_movies": 0,
        "total_ratings": 0,
        "load_attempts": 1,
    }


def test_load_data_rolls_back_and_reraises_on_db_error(
    mock_db_engine: tuple[MagicMock, MagicMock],
    sample_movies_df: pd.DataFrame,
    sample_ratings_df: pd.DataFrame,
) -> None:
    """Database errors propagate so engine.begin() rolls back the transaction."""
    engine, conn = mock_db_engine
    conn.execute.side_effect = RuntimeError("simulated database failure")

    with pytest.raises(RuntimeError, match="simulated database failure"):
        load_data(sample_movies_df, sample_ratings_df, db_engine=engine)


def test_load_data_sequential_rerun_idempotency(
    sample_movies_df: pd.DataFrame,
    sample_ratings_df: pd.DataFrame,
) -> None:
    """Sequential reruns insert 0 duplicates while still loading genuinely new records.

    Uses a stateful fake SQLAlchemy connection to validate load_data's SQL contract
    and rerun counts without touching live PostgreSQL or relying on SQLite syntax.
    """
    stateful_engine = _build_stateful_load_engine()

    def _fake_to_sql(self: pd.DataFrame, name: str, con: object, **kwargs: object) -> None:
        con.stage_frame(name, self)  # type: ignore[attr-defined]

    with patch.object(pd.DataFrame, "to_sql", new=_fake_to_sql):
        first_run = load_data(sample_movies_df, sample_ratings_df, db_engine=stateful_engine)
        second_run = load_data(sample_movies_df, sample_ratings_df, db_engine=stateful_engine)

        incremental_movies = pd.concat(
            [
                sample_movies_df.iloc[[0]],
                pd.DataFrame(
                    {"movieId": [4], "title": ["Waiting to Exhale (1995)"], "genres": ["Comedy|Drama"]}
                ),
            ],
            ignore_index=True,
        )
        incremental_ratings = pd.concat(
            [
                sample_ratings_df.iloc[[0]],
                pd.DataFrame(
                    {"userId": [3], "movieId": [4], "rating": [4.5], "timestamp": [964984000]}
                ),
            ],
            ignore_index=True,
        )
        third_run = load_data(incremental_movies, incremental_ratings, db_engine=stateful_engine)

    assert first_run == {
        "movies_inserted": 3,
        "movies_skipped": 0,
        "ratings_inserted": 3,
        "ratings_skipped": 0,
        "total_movies": 3,
        "total_ratings": 3,
        "load_attempts": 1,
    }
    assert second_run == {
        "movies_inserted": 0,
        "movies_skipped": 3,
        "ratings_inserted": 0,
        "ratings_skipped": 3,
        "total_movies": 3,
        "total_ratings": 3,
        "load_attempts": 1,
    }
    assert third_run == {
        "movies_inserted": 1,
        "movies_skipped": 1,
        "ratings_inserted": 1,
        "ratings_skipped": 1,
        "total_movies": 4,
        "total_ratings": 4,
        "load_attempts": 1,
    }


def test_create_tables_with_mock_engine(
    mock_db_engine: tuple[MagicMock, MagicMock],
    tmp_path: Path,
) -> None:
    """create_tables executes sql/create_tables.sql inside a transaction and checks path."""
    engine, conn = mock_db_engine
    create_tables(db_engine=engine)
    conn.exec_driver_sql.assert_called_once()
    ddl_sql = conn.exec_driver_sql.call_args.args[0]
    assert "CREATE TABLE IF NOT EXISTS movies" in ddl_sql
    assert "CREATE TABLE IF NOT EXISTS ratings" in ddl_sql

    with pytest.raises(FileNotFoundError):
        create_tables(sql_file=tmp_path / "missing.sql", db_engine=engine)
