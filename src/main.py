"""Main orchestration entrypoint for the Movie Rating Data Pipeline."""

import logging
from pathlib import Path
import sys
from typing import Any

from sqlalchemy.engine import Engine

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if __package__ in (None, "") and _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.config import DEFAULT_PIPELINE_CONFIG, PipelineConfig, setup_logging
from src.data_quality import (
    attach_load_metrics_to_report,
    export_quality_report,
    run_pre_load_quality_checks,
    verify_transformed_data_quality,
)
from src.extract import extract_data
from src.load import load_data
from src.transform import transform_data

logger = logging.getLogger(__name__)


def run_pipeline(
    config: PipelineConfig = DEFAULT_PIPELINE_CONFIG,
    db_engine: Engine | None = None,
    configure_logging: bool = True,
) -> dict[str, Any]:
    """Execute the complete Movie Rating Data Pipeline (Extract, Validate, Transform, Load)."""
    if configure_logging:
        setup_logging(config.log_file)

    logger.info("=" * 60)
    logger.info("MOVIE RATING DATA PIPELINE STARTED")
    logger.info("=" * 60)

    try:
        logger.info("STEP 1: DATA EXTRACTION")
        raw_movies_df, raw_ratings_df = extract_data(config=config)
        extracted_movies_count = len(raw_movies_df)
        extracted_ratings_count = len(raw_ratings_df)

        logger.info("STEP 2: PRE-TRANSFORMATION DATA QUALITY CHECKS")
        quality_report = run_pre_load_quality_checks(
            raw_movies_df,
            raw_ratings_df,
            config=config,
        )

        logger.info("STEP 3: DATA TRANSFORMATION")
        clean_movies_df, clean_ratings_df = transform_data(
            raw_movies_df,
            raw_ratings_df,
            config=config,
        )

        logger.info("STEP 4: POST-TRANSFORMATION DATA QUALITY VERIFICATION")
        verify_transformed_data_quality(
            clean_movies_df,
            clean_ratings_df,
            quality_report,
            config=config,
        )

        logger.info("STEP 5: DATABASE LOADING")
        load_summary = load_data(
            clean_movies_df,
            clean_ratings_df,
            db_engine=db_engine,
            chunk_size=config.load_chunk_size,
        )

        attach_load_metrics_to_report(quality_report, load_summary)
        report_path = export_quality_report(
            quality_report,
            output_path=config.quality_report_file,
        )

        summary: dict[str, Any] = {
            "status": "SUCCESS",
            "data_quality_status": quality_report.overall_status,
            "data_quality_warnings": len(quality_report.warnings),
            "data_quality_report": str(report_path),
            "movies_extracted": extracted_movies_count,
            "movies_invalid": quality_report.movies.invalid_records,
            "movies_transformed": len(clean_movies_df),
            "movies_inserted": load_summary["movies_inserted"],
            "total_movies": load_summary["total_movies"],
            "ratings_extracted": extracted_ratings_count,
            "ratings_invalid": quality_report.ratings.invalid_records,
            "ratings_transformed": len(clean_ratings_df),
            "ratings_inserted": load_summary["ratings_inserted"],
            "total_ratings": load_summary["total_ratings"],
            "log_file": str(config.log_file),
        }

        logger.info("=" * 60)
        logger.info("PIPELINE EXECUTION SUMMARY")
        logger.info("Status: %s (Data Quality: %s)", summary["status"], summary["data_quality_status"])
        logger.info("\n%s", quality_report.format_summary())
        logger.info("Log file: %s", summary["log_file"])
        logger.info("Quality report file: %s", summary["data_quality_report"])
        logger.info("=" * 60)
        logger.info("PIPELINE COMPLETED SUCCESSFULLY")

        return summary

    except Exception:
        logger.exception("PIPELINE EXECUTION FAILED")
        raise


if __name__ == "__main__":
    run_pipeline()
