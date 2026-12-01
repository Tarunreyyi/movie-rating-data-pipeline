
import logging
from pathlib import Path

from extract import extract_data
from transform import transform_data
from load import load_data


# Project directory
BASE_DIR = Path(__file__).resolve().parent.parent

# Create logs directory if it doesn't exist
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)

LOG_FILE = LOG_DIR / "pipeline.log"


# Configure logging for the complete pipeline
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler()
    ],
    force=True
)

logger = logging.getLogger(__name__)


def run_pipeline():
    """Execute the complete Movie Rating Data Pipeline."""

    logger.info("=" * 60)
    logger.info("MOVIE RATING DATA PIPELINE STARTED")
    logger.info("=" * 60)

    try:
        # STEP 1: EXTRACTION
        logger.info("STEP 1: DATA EXTRACTION")

        movies_df, ratings_df = extract_data()

        # STEP 2: TRANSFORMATION
        logger.info("STEP 2: DATA TRANSFORMATION")

        movies_df, ratings_df = transform_data(
            movies_df,
            ratings_df
        )

        # STEP 3: LOADING
        logger.info("STEP 3: DATABASE LOADING")

        load_summary = load_data(
            movies_df,
            ratings_df
        )

        # STEP 4: EXECUTION SUMMARY
        logger.info("=" * 60)
        logger.info("PIPELINE EXECUTION SUMMARY")
        logger.info("=" * 60)

        print("\n========== FINAL PIPELINE SUMMARY ==========")
        print("Pipeline status: SUCCESS")
        print(f"Movies extracted: {len(movies_df)}")
        print(f"Ratings extracted: {len(ratings_df)}")
        print(f"Movies inserted: {load_summary['movies_inserted']}")
        print(f"Ratings inserted: {load_summary['ratings_inserted']}")
        print(f"Total movies in database: {load_summary['total_movies']}")
        print(f"Total ratings in database: {load_summary['total_ratings']}")
        print(f"Log file: {LOG_FILE}")
        print("============================================")

        logger.info("PIPELINE COMPLETED SUCCESSFULLY")

    except Exception:
        logger.exception("PIPELINE EXECUTION FAILED")
        print("\nPIPELINE FAILED. Check logs/pipeline.log for details.")
        raise


if __name__ == "__main__":
    run_pipeline()
