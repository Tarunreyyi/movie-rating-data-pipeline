"""Shared pytest fixtures and safety guards for the Movie Rating Data Pipeline."""

from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import psycopg2
import pytest


@pytest.fixture(autouse=True)
def block_live_postgres_connections(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prevent any test from loading .env or connecting to live PostgreSQL."""

    def _forbidden_connect(*args: object, **kwargs: object) -> None:
        raise RuntimeError(
            "Live PostgreSQL connections are forbidden during automated tests."
        )

    monkeypatch.setattr(psycopg2, "connect", _forbidden_connect)
    monkeypatch.setattr("src.config.load_dotenv", lambda *args, **kwargs: False)


@pytest.fixture
def sample_movies_df() -> pd.DataFrame:
    """Return a small valid movies DataFrame matching MovieLens schema."""
    return pd.DataFrame(
        {
            "movieId": [1, 2, 3],
            "title": ["Toy Story (1995)", "Jumanji (1995)", "Grumpier Old Men (1995)"],
            "genres": [
                "Adventure|Animation|Children|Comedy|Fantasy",
                "Adventure|Children|Fantasy",
                "Comedy|Romance",
            ],
        }
    )


@pytest.fixture
def sample_ratings_df() -> pd.DataFrame:
    """Return a small valid ratings DataFrame matching MovieLens schema."""
    return pd.DataFrame(
        {
            "userId": [1, 1, 2],
            "movieId": [1, 2, 1],
            "rating": [4.0, 3.5, 5.0],
            "timestamp": [964982703, 964981247, 964982224],
        }
    )


@pytest.fixture
def sample_csv_paths(
    tmp_path: Path,
    sample_movies_df: pd.DataFrame,
    sample_ratings_df: pd.DataFrame,
) -> tuple[Path, Path]:
    """Write sample movies and ratings DataFrames to temporary CSV files."""
    movies_path = tmp_path / "movies.csv"
    ratings_path = tmp_path / "ratings.csv"
    sample_movies_df.to_csv(movies_path, index=False)
    sample_ratings_df.to_csv(ratings_path, index=False)
    return movies_path, ratings_path


@pytest.fixture
def mock_db_engine() -> tuple[MagicMock, MagicMock]:
    """Return a mocked SQLAlchemy (engine, connection) pair with context managers."""
    mock_conn = MagicMock()
    mock_engine = MagicMock()

    @contextmanager
    def _fake_begin():
        yield mock_conn

    @contextmanager
    def _fake_connect():
        yield mock_conn

    mock_engine.begin.side_effect = _fake_begin
    mock_engine.connect.side_effect = _fake_connect
    return mock_engine, mock_conn
