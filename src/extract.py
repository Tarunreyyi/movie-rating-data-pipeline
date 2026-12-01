
import logging
from pathlib import Path

import pandas as pd

# Project root directory
BASE_DIR = Path(__file__).resolve().parent.parent

# Dataset paths
MOVIES_FILE = BASE_DIR / "data" / "movies.csv"
RATINGS_FILE = BASE_DIR / "data" / "ratings.csv"

logger = logging.getLogger(__name__)


def extract_data():
    """Extract movie and rating data from CSV files."""

    logger.info("Starting data extraction...")

    if not MOVIES_FILE.exists():
        raise FileNotFoundError(f"Movies file not found: {MOVIES_FILE}")

    if not RATINGS_FILE.exists():
        raise FileNotFoundError(f"Ratings file not found: {RATINGS_FILE}")

    movies_df = pd.read_csv(MOVIES_FILE)
    ratings_df = pd.read_csv(RATINGS_FILE)

    logger.info("Movies extracted: %s rows", len(movies_df))
    logger.info("Ratings extracted: %s rows", len(ratings_df))

    print("\n--- EXTRACTION SUMMARY ---")
    print(f"Movies: {movies_df.shape[0]} rows, {movies_df.shape[1]} columns")
    print(f"Ratings: {ratings_df.shape[0]} rows, {ratings_df.shape[1]} columns")

    logger.info("Data extraction completed successfully.")

    return movies_df, ratings_df


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s"
    )

    extract_data()
