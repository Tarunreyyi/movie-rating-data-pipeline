"""CSV extraction functions for MovieLens movie and rating datasets."""

import logging
from pathlib import Path
import sys

import pandas as pd

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if __package__ in (None, "") and _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.config import DEFAULT_PIPELINE_CONFIG, PipelineConfig, setup_logging

logger = logging.getLogger(__name__)


def extract_csv(file_path: Path, dataset_name: str) -> pd.DataFrame:
    """Read and validate a single CSV dataset from disk."""
    if not file_path.exists():
        raise FileNotFoundError(f"{dataset_name} file not found: {file_path}")

    try:
        dataframe = pd.read_csv(file_path)
    except pd.errors.EmptyDataError as exc:
        raise ValueError(f"{dataset_name} CSV file is empty: {file_path}") from exc

    if dataframe.empty:
        logger.warning("%s dataset contains 0 data rows: %s", dataset_name, file_path)

    logger.info(
        "%s extracted: %s rows, %s columns",
        dataset_name,
        dataframe.shape[0],
        dataframe.shape[1],
    )
    return dataframe


def extract_data(
    movies_file: Path | None = None,
    ratings_file: Path | None = None,
    config: PipelineConfig = DEFAULT_PIPELINE_CONFIG,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Extract movie and rating data from CSV files."""
    logger.info("Starting data extraction...")

    movies_path = movies_file or config.movies_file
    ratings_path = ratings_file or config.ratings_file

    movies_df = extract_csv(movies_path, "Movies")
    ratings_df = extract_csv(ratings_path, "Ratings")

    logger.info("Data extraction completed successfully.")
    return movies_df, ratings_df


if __name__ == "__main__":
    setup_logging()
    extract_data()
