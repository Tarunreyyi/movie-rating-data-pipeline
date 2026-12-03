"""Tests for CSV extraction and script/module execution compatibility."""

from pathlib import Path
import subprocess
import sys

import pandas as pd
import pytest

from src.config import DEFAULT_PIPELINE_CONFIG
from src.extract import extract_csv, extract_data


def test_extract_data_from_temp_csvs(sample_csv_paths: tuple[Path, Path]) -> None:
    """extract_data reads valid movies and ratings CSV files accurately."""
    movies_path, ratings_path = sample_csv_paths
    movies_df, ratings_df = extract_data(
        movies_file=movies_path,
        ratings_file=ratings_path,
    )

    assert len(movies_df) == 3
    assert list(movies_df.columns) == ["movieId", "title", "genres"]
    assert len(ratings_df) == 3
    assert list(ratings_df.columns) == ["userId", "movieId", "rating", "timestamp"]


def test_extract_data_real_movielens_csvs() -> None:
    """Read-only check verifying the repository MovieLens CSVs extract expected counts."""
    movies_df, ratings_df = extract_data()
    assert movies_df.shape == (9742, 3)
    assert ratings_df.shape == (100836, 4)


def test_extract_missing_file_raises(tmp_path: Path) -> None:
    """Missing CSV files raise FileNotFoundError."""
    missing = tmp_path / "does_not_exist.csv"
    with pytest.raises(FileNotFoundError):
        extract_csv(missing, "Movies")


def test_extract_empty_file_raises(tmp_path: Path) -> None:
    """Completely empty 0-byte CSV files raise ValueError."""
    empty_csv = tmp_path / "empty.csv"
    empty_csv.write_text("", encoding="utf-8")

    with pytest.raises(ValueError, match="empty"):
        extract_csv(empty_csv, "Ratings")


def test_extract_header_only_csv_returns_empty_dataframe(tmp_path: Path) -> None:
    """Header-only CSVs return an empty DataFrame preserving column names."""
    movies_csv = tmp_path / "movies.csv"
    ratings_csv = tmp_path / "ratings.csv"
    movies_csv.write_text("movieId,title,genres\n", encoding="utf-8")
    ratings_csv.write_text("userId,movieId,rating,timestamp\n", encoding="utf-8")

    movies_df, ratings_df = extract_data(
        movies_file=movies_csv,
        ratings_file=ratings_csv,
    )
    assert isinstance(movies_df, pd.DataFrame)
    assert movies_df.empty
    assert list(movies_df.columns) == ["movieId", "title", "genres"]
    assert ratings_df.empty
    assert list(ratings_df.columns) == ["userId", "movieId", "rating", "timestamp"]


@pytest.mark.parametrize(
    "args",
    [
        ["src/extract.py"],
        ["-m", "src.extract"],
    ],
)
def test_script_and_module_execution_compatibility(args: list[str]) -> None:
    """Both direct script execution and -m module execution work from repo root."""
    result = subprocess.run(
        [sys.executable, *args],
        cwd=DEFAULT_PIPELINE_CONFIG.base_dir,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "Data extraction completed successfully." in result.stderr or (
        "Data extraction completed successfully." in result.stdout
    )
