"""Main orchestration entrypoint for the Movie Rating Data Pipeline."""

from contextlib import contextmanager
from datetime import datetime, timezone
import logging
from pathlib import Path
import sys
import time
from typing import Any, Iterator

from sqlalchemy.engine import Engine

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if __package__ in (None, "") and _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.config import DEFAULT_PIPELINE_CONFIG, PipelineConfig, setup_logging
from src.data_quality import (
    DataQualityReport,
    attach_load_metrics_to_report,
    export_quality_report,
    run_pre_load_quality_checks,
    verify_transformed_data_quality,
)
from src.extract import extract_data
from src.load import load_data
from src.observability import (
    FailureDetails,
    PipelineExecutionReport,
    export_execution_report,
    sanitize_error_message,
)
from src.transform import transform_data

logger = logging.getLogger(__name__)


@contextmanager
def _track_step(
    step_name: str,
    step_durations: dict[str, float],
    step_state: dict[str, str],
) -> Iterator[None]:
    """Record execution duration for a pipeline step even if it fails."""
    step_state["current"] = step_name
    start = time.perf_counter()
    try:
        yield
    finally:
        step_durations[step_name] = round(time.perf_counter() - start, 6)


def run_pipeline(
    config: PipelineConfig = DEFAULT_PIPELINE_CONFIG,
    db_engine: Engine | None = None,
    configure_logging: bool = True,
) -> dict[str, Any]:
    """Execute the complete Movie Rating Data Pipeline with observability and reporting."""
    if configure_logging:
        setup_logging(config.log_file)

    started_at = datetime.now(timezone.utc).isoformat()
    pipeline_start = time.perf_counter()
    step_durations: dict[str, float] = {}
    step_state: dict[str, str] = {"current": "initialization"}
    load_tracker: dict[str, int] = {"attempts": 0}

    extracted_movies_count = 0
    extracted_ratings_count = 0
    transformed_movies_count = 0
    transformed_ratings_count = 0
    quality_report: DataQualityReport | None = None

    logger.info("=" * 60)
    logger.info("MOVIE RATING DATA PIPELINE STARTED")
    logger.info("=" * 60)

    try:
        logger.info("STEP 1: DATA EXTRACTION")
        with _track_step("extract", step_durations, step_state):
            raw_movies_df, raw_ratings_df = extract_data(config=config)
            extracted_movies_count = len(raw_movies_df)
            extracted_ratings_count = len(raw_ratings_df)

        logger.info("STEP 2: PRE-TRANSFORMATION DATA QUALITY CHECKS")
        with _track_step("pre_quality_checks", step_durations, step_state):
            quality_report = run_pre_load_quality_checks(
                raw_movies_df,
                raw_ratings_df,
                config=config,
            )

        logger.info("STEP 3: DATA TRANSFORMATION")
        with _track_step("transform", step_durations, step_state):
            clean_movies_df, clean_ratings_df = transform_data(
                raw_movies_df,
                raw_ratings_df,
                config=config,
            )
            transformed_movies_count = len(clean_movies_df)
            transformed_ratings_count = len(clean_ratings_df)

        logger.info("STEP 4: POST-TRANSFORMATION DATA QUALITY VERIFICATION")
        with _track_step("post_quality_checks", step_durations, step_state):
            verify_transformed_data_quality(
                clean_movies_df,
                clean_ratings_df,
                quality_report,
                config=config,
            )

        logger.info("STEP 5: DATABASE LOADING")
        with _track_step("load", step_durations, step_state):
            load_summary = load_data(
                clean_movies_df,
                clean_ratings_df,
                db_engine=db_engine,
                chunk_size=config.load_chunk_size,
                max_attempts=config.db_retry_max_attempts,
                base_delay_seconds=config.db_retry_base_delay_seconds,
                max_delay_seconds=config.db_retry_max_delay_seconds,
                attempt_tracker=load_tracker,
            )

        attach_load_metrics_to_report(quality_report, load_summary)
        quality_report_path = export_quality_report(
            quality_report,
            output_path=config.quality_report_file,
        )

        ended_at = datetime.now(timezone.utc).isoformat()
        total_duration = round(time.perf_counter() - pipeline_start, 6)
        load_attempts = load_summary["load_attempts"]
        retry_attempts = max(0, load_attempts - 1)

        record_counts = {
            "movies": {
                "extracted": extracted_movies_count,
                "invalid": quality_report.movies.invalid_records,
                "transformed": transformed_movies_count,
                "inserted": load_summary["movies_inserted"],
                "skipped": load_summary["movies_skipped"],
                "db_total": load_summary["total_movies"],
            },
            "ratings": {
                "extracted": extracted_ratings_count,
                "invalid": quality_report.ratings.invalid_records,
                "transformed": transformed_ratings_count,
                "inserted": load_summary["ratings_inserted"],
                "skipped": load_summary["ratings_skipped"],
                "db_total": load_summary["total_ratings"],
            },
        }

        execution_report = PipelineExecutionReport(
            status="SUCCESS",
            started_at=started_at,
            ended_at=ended_at,
            total_duration_seconds=total_duration,
            step_durations_seconds=step_durations,
            record_counts=record_counts,
            data_quality_status=quality_report.overall_status,
            data_quality_warnings=len(quality_report.warnings),
            load_attempts=load_attempts,
            retry_attempts=retry_attempts,
            failure=None,
        )
        execution_report_path = export_execution_report(
            execution_report,
            output_path=config.execution_report_file,
        )

        summary: dict[str, Any] = {
            "status": "SUCCESS",
            "started_at": started_at,
            "ended_at": ended_at,
            "total_duration_seconds": total_duration,
            "step_durations_seconds": step_durations,
            "data_quality_status": quality_report.overall_status,
            "data_quality_warnings": len(quality_report.warnings),
            "data_quality_report": str(quality_report_path),
            "execution_report": str(execution_report_path),
            "movies_extracted": extracted_movies_count,
            "movies_invalid": quality_report.movies.invalid_records,
            "movies_transformed": transformed_movies_count,
            "movies_inserted": load_summary["movies_inserted"],
            "movies_skipped": load_summary["movies_skipped"],
            "total_movies": load_summary["total_movies"],
            "ratings_extracted": extracted_ratings_count,
            "ratings_invalid": quality_report.ratings.invalid_records,
            "ratings_transformed": transformed_ratings_count,
            "ratings_inserted": load_summary["ratings_inserted"],
            "ratings_skipped": load_summary["ratings_skipped"],
            "total_ratings": load_summary["total_ratings"],
            "load_attempts": load_attempts,
            "retry_attempts": retry_attempts,
            "log_file": str(config.log_file),
        }

        logger.info("=" * 60)
        logger.info("PIPELINE EXECUTION SUMMARY")
        logger.info(
            "Status: %s (Data Quality: %s, Duration: %.3fs, Load attempts: %s)",
            summary["status"],
            summary["data_quality_status"],
            summary["total_duration_seconds"],
            summary["load_attempts"],
        )
        logger.info("Step durations (s): %s", step_durations)
        logger.info(
            "Movies — extracted: %s, invalid: %s, transformed: %s, inserted: %s, skipped: %s, db_total: %s",
            summary["movies_extracted"],
            summary["movies_invalid"],
            summary["movies_transformed"],
            summary["movies_inserted"],
            summary["movies_skipped"],
            summary["total_movies"],
        )
        logger.info(
            "Ratings — extracted: %s, invalid: %s, transformed: %s, inserted: %s, skipped: %s, db_total: %s",
            summary["ratings_extracted"],
            summary["ratings_invalid"],
            summary["ratings_transformed"],
            summary["ratings_inserted"],
            summary["ratings_skipped"],
            summary["total_ratings"],
        )
        logger.info("\n%s", quality_report.format_summary())
        logger.info("Log file: %s", summary["log_file"])
        logger.info("Quality report file: %s", summary["data_quality_report"])
        logger.info("Execution report file: %s", summary["execution_report"])
        logger.info("=" * 60)
        logger.info("PIPELINE COMPLETED SUCCESSFULLY")

        return summary

    except Exception as exc:
        ended_at = datetime.now(timezone.utc).isoformat()
        total_duration = round(time.perf_counter() - pipeline_start, 6)
        failed_step = step_state["current"]
        load_attempts = load_tracker["attempts"]
        retry_attempts = max(0, load_attempts - 1) if load_attempts > 0 else 0

        failure_details = FailureDetails(
            failed_step=failed_step,
            error_category=type(exc).__name__,
            error_message=sanitize_error_message(str(exc)),
            retry_attempts=retry_attempts,
            final_status="FAILED",
        )

        failure_report = PipelineExecutionReport(
            status="FAILED",
            started_at=started_at,
            ended_at=ended_at,
            total_duration_seconds=total_duration,
            step_durations_seconds=step_durations,
            record_counts={
                "movies": {
                    "extracted": extracted_movies_count,
                    "invalid": quality_report.movies.invalid_records if quality_report else 0,
                    "transformed": transformed_movies_count,
                    "inserted": 0,
                    "skipped": 0,
                    "db_total": 0,
                },
                "ratings": {
                    "extracted": extracted_ratings_count,
                    "invalid": quality_report.ratings.invalid_records if quality_report else 0,
                    "transformed": transformed_ratings_count,
                    "inserted": 0,
                    "skipped": 0,
                    "db_total": 0,
                },
            },
            data_quality_status=quality_report.overall_status if quality_report else "FAIL",
            data_quality_warnings=len(quality_report.warnings) if quality_report else 0,
            load_attempts=load_attempts,
            retry_attempts=retry_attempts,
            failure=failure_details,
        )

        try:
            export_execution_report(
                failure_report,
                output_path=config.execution_report_file,
            )
        except Exception:
            logger.warning(
                "Could not export failure execution report to %s.",
                config.execution_report_file,
                exc_info=True,
            )

        logger.exception(
            "PIPELINE EXECUTION FAILED at step '%s' (%s, retries=%s)",
            failed_step,
            failure_details.error_category,
            retry_attempts,
        )
        raise


if __name__ == "__main__":
    run_pipeline()
