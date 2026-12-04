"""Task-level stage wrappers enabling Airflow to orchestrate existing ETL functions."""

from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import re
import sys
import time
from typing import Any

import pandas as pd
from sqlalchemy.engine import Engine

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if __package__ in (None, "") and _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.config import BASE_DIR, DEFAULT_PIPELINE_CONFIG, PipelineConfig
from src.data_quality import (
    DataQualityReport,
    DatasetQualityReport,
    RuleResult,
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

DEFAULT_STAGING_ROOT: Path = BASE_DIR / "staging"
_SAFE_RUN_ID_RE = re.compile(r"[^A-Za-z0-9_.-]+")


def get_run_staging_dir(
    run_id: str,
    staging_root: Path | None = None,
) -> Path:
    """Return a filesystem-safe per-run staging directory for intermediate CSVs."""
    root = staging_root or DEFAULT_STAGING_ROOT
    safe_id = _SAFE_RUN_ID_RE.sub("_", run_id).strip("_") or "manual_run"
    run_dir = root / safe_id
    run_dir.mkdir(parents=True, exist_ok=True)
    return run_dir


def _serialize_quality_report(report: DataQualityReport, path: Path) -> Path:
    """Persist intermediate DataQualityReport state between orchestration tasks."""
    path.write_text(json.dumps(report.to_dict(), indent=2), encoding="utf-8")
    return path


def _load_quality_report(path: Path) -> DataQualityReport:
    """Reconstruct a DataQualityReport dataclass from an intermediate JSON file."""
    payload = json.loads(path.read_text(encoding="utf-8"))

    def _build_dataset(raw: dict[str, Any]) -> DatasetQualityReport:
        rules = [RuleResult(**rule) for rule in raw.get("rules", [])]
        return DatasetQualityReport(
            dataset=raw["dataset"],
            total_rows_checked=int(raw["total_rows_checked"]),
            valid_records=int(raw["valid_records"]),
            invalid_records=int(raw["invalid_records"]),
            duplicate_count=int(raw["duplicate_count"]),
            missing_value_counts={k: int(v) for k, v in raw["missing_value_counts"].items()},
            rules=rules,
            status=raw["status"],
        )

    return DataQualityReport(
        generated_at=payload["generated_at"],
        overall_status=payload["overall_status"],
        movies=_build_dataset(payload["movies"]),
        ratings=_build_dataset(payload["ratings"]),
        stage_counts=payload["stage_counts"],
        warnings=list(payload.get("warnings", [])),
        errors=list(payload.get("errors", [])),
    )


def stage_extract(
    run_id: str,
    config: PipelineConfig | None = None,
    staging_root: Path | None = None,
) -> dict[str, Any]:
    """Run CSV extraction and stage raw DataFrames to shared storage."""
    effective_config = config or DEFAULT_PIPELINE_CONFIG
    started_at = datetime.now(timezone.utc).isoformat()
    start = time.perf_counter()

    raw_movies_df, raw_ratings_df = extract_data(config=effective_config)
    run_dir = get_run_staging_dir(run_id, staging_root=staging_root)

    movies_path = run_dir / "raw_movies.csv"
    ratings_path = run_dir / "raw_ratings.csv"
    raw_movies_df.to_csv(movies_path, index=False)
    raw_ratings_df.to_csv(ratings_path, index=False)

    duration = round(time.perf_counter() - start, 6)
    return {
        "started_at": started_at,
        "movies_path": str(movies_path),
        "ratings_path": str(ratings_path),
        "movies_extracted": len(raw_movies_df),
        "ratings_extracted": len(raw_ratings_df),
        "duration_seconds": duration,
    }


def stage_pre_validate(
    extract_meta: dict[str, Any],
    run_id: str,
    config: PipelineConfig | None = None,
    staging_root: Path | None = None,
) -> dict[str, Any]:
    """Run pre-transformation data quality checks on staged raw CSVs."""
    effective_config = config or DEFAULT_PIPELINE_CONFIG
    start = time.perf_counter()

    raw_movies_df = pd.read_csv(extract_meta["movies_path"])
    raw_ratings_df = pd.read_csv(extract_meta["ratings_path"])

    report = run_pre_load_quality_checks(raw_movies_df, raw_ratings_df, config=effective_config)

    run_dir = get_run_staging_dir(run_id, staging_root=staging_root)
    report_path = _serialize_quality_report(report, run_dir / "quality_report.json")
    duration = round(time.perf_counter() - start, 6)

    return {
        "quality_report_path": str(report_path),
        "overall_status": report.overall_status,
        "warnings_count": len(report.warnings),
        "movies_invalid": report.movies.invalid_records,
        "ratings_invalid": report.ratings.invalid_records,
        "duration_seconds": duration,
    }


def stage_transform(
    extract_meta: dict[str, Any],
    run_id: str,
    config: PipelineConfig | None = None,
    staging_root: Path | None = None,
) -> dict[str, Any]:
    """Run data transformation and stage cleaned DataFrames to shared storage."""
    effective_config = config or DEFAULT_PIPELINE_CONFIG
    start = time.perf_counter()

    raw_movies_df = pd.read_csv(extract_meta["movies_path"])
    raw_ratings_df = pd.read_csv(extract_meta["ratings_path"])

    clean_movies_df, clean_ratings_df = transform_data(
        raw_movies_df,
        raw_ratings_df,
        config=effective_config,
    )

    run_dir = get_run_staging_dir(run_id, staging_root=staging_root)
    clean_movies_path = run_dir / "clean_movies.csv"
    clean_ratings_path = run_dir / "clean_ratings.csv"
    clean_movies_df.to_csv(clean_movies_path, index=False)
    clean_ratings_df.to_csv(clean_ratings_path, index=False)

    duration = round(time.perf_counter() - start, 6)
    return {
        "clean_movies_path": str(clean_movies_path),
        "clean_ratings_path": str(clean_ratings_path),
        "movies_transformed": len(clean_movies_df),
        "ratings_transformed": len(clean_ratings_df),
        "duration_seconds": duration,
    }


def stage_post_validate(
    transform_meta: dict[str, Any],
    pre_validate_meta: dict[str, Any],
    config: PipelineConfig | None = None,
) -> dict[str, Any]:
    """Verify transformed DataFrames contain zero invalid records before DB load."""
    effective_config = config or DEFAULT_PIPELINE_CONFIG
    start = time.perf_counter()

    clean_movies_df = pd.read_csv(transform_meta["clean_movies_path"])
    clean_ratings_df = pd.read_csv(transform_meta["clean_ratings_path"])
    quality_path = Path(pre_validate_meta["quality_report_path"])
    report = _load_quality_report(quality_path)

    verify_transformed_data_quality(
        clean_movies_df,
        clean_ratings_df,
        report,
        config=effective_config,
    )
    _serialize_quality_report(report, quality_path)
    duration = round(time.perf_counter() - start, 6)

    return {
        "quality_report_path": str(quality_path),
        "overall_status": report.overall_status,
        "duration_seconds": duration,
    }


def stage_load(
    extract_meta: dict[str, Any],
    pre_validate_meta: dict[str, Any],
    transform_meta: dict[str, Any],
    post_validate_meta: dict[str, Any],
    config: PipelineConfig | None = None,
    db_engine: Engine | None = None,
) -> dict[str, Any]:
    """Load cleaned CSVs into PostgreSQL and export data quality & execution reports."""
    effective_config = config or DEFAULT_PIPELINE_CONFIG
    start = time.perf_counter()

    clean_movies_df = pd.read_csv(transform_meta["clean_movies_path"])
    clean_ratings_df = pd.read_csv(transform_meta["clean_ratings_path"])
    report = _load_quality_report(Path(post_validate_meta["quality_report_path"]))

    load_tracker: dict[str, int] = {"attempts": 0}
    load_summary = load_data(
        clean_movies_df,
        clean_ratings_df,
        db_engine=db_engine,
        chunk_size=effective_config.load_chunk_size,
        max_attempts=effective_config.db_retry_max_attempts,
        base_delay_seconds=effective_config.db_retry_base_delay_seconds,
        max_delay_seconds=effective_config.db_retry_max_delay_seconds,
        attempt_tracker=load_tracker,
    )

    load_duration = round(time.perf_counter() - start, 6)
    ended_at = datetime.now(timezone.utc).isoformat()

    attach_load_metrics_to_report(report, load_summary)
    quality_report_path = export_quality_report(
        report,
        output_path=effective_config.quality_report_file,
    )

    step_durations = {
        "extract": float(extract_meta["duration_seconds"]),
        "pre_quality_checks": float(pre_validate_meta["duration_seconds"]),
        "transform": float(transform_meta["duration_seconds"]),
        "post_quality_checks": float(post_validate_meta["duration_seconds"]),
        "load": load_duration,
    }
    total_duration = round(sum(step_durations.values()), 6)
    load_attempts = int(load_summary["load_attempts"])
    retry_attempts = max(0, load_attempts - 1)

    record_counts = {
        "movies": {
            "extracted": int(extract_meta["movies_extracted"]),
            "invalid": int(pre_validate_meta["movies_invalid"]),
            "transformed": int(transform_meta["movies_transformed"]),
            "inserted": int(load_summary["movies_inserted"]),
            "skipped": int(load_summary["movies_skipped"]),
            "db_total": int(load_summary["total_movies"]),
        },
        "ratings": {
            "extracted": int(extract_meta["ratings_extracted"]),
            "invalid": int(pre_validate_meta["ratings_invalid"]),
            "transformed": int(transform_meta["ratings_transformed"]),
            "inserted": int(load_summary["ratings_inserted"]),
            "skipped": int(load_summary["ratings_skipped"]),
            "db_total": int(load_summary["total_ratings"]),
        },
    }

    execution_report = PipelineExecutionReport(
        status="SUCCESS",
        started_at=str(extract_meta["started_at"]),
        ended_at=ended_at,
        total_duration_seconds=total_duration,
        step_durations_seconds=step_durations,
        record_counts=record_counts,
        data_quality_status=report.overall_status,
        data_quality_warnings=len(report.warnings),
        load_attempts=load_attempts,
        retry_attempts=retry_attempts,
        failure=None,
    )
    execution_report_path = export_execution_report(
        execution_report,
        output_path=effective_config.execution_report_file,
    )

    return {
        "status": "SUCCESS",
        "data_quality_status": report.overall_status,
        "data_quality_report": str(quality_report_path),
        "execution_report": str(execution_report_path),
        "movies_inserted": int(load_summary["movies_inserted"]),
        "movies_skipped": int(load_summary["movies_skipped"]),
        "total_movies": int(load_summary["total_movies"]),
        "ratings_inserted": int(load_summary["ratings_inserted"]),
        "ratings_skipped": int(load_summary["ratings_skipped"]),
        "total_ratings": int(load_summary["total_ratings"]),
        "load_attempts": load_attempts,
        "total_duration_seconds": total_duration,
    }


def record_airflow_task_failure(
    failed_step: str,
    exc: BaseException,
    extract_meta: dict[str, Any] | None = None,
    pre_validate_meta: dict[str, Any] | None = None,
    transform_meta: dict[str, Any] | None = None,
    post_validate_meta: dict[str, Any] | None = None,
    retry_attempts: int = 0,
    config: PipelineConfig | None = None,
) -> Path | None:
    """Export a sanitized FAILED execution report when an Airflow task fails."""
    effective_config = config or DEFAULT_PIPELINE_CONFIG
    step_durations: dict[str, float] = {}
    if extract_meta and "duration_seconds" in extract_meta:
        step_durations["extract"] = float(extract_meta["duration_seconds"])
    if pre_validate_meta and "duration_seconds" in pre_validate_meta:
        step_durations["pre_quality_checks"] = float(pre_validate_meta["duration_seconds"])
    if transform_meta and "duration_seconds" in transform_meta:
        step_durations["transform"] = float(transform_meta["duration_seconds"])
    if post_validate_meta and "duration_seconds" in post_validate_meta:
        step_durations["post_quality_checks"] = float(post_validate_meta["duration_seconds"])

    failure_details = FailureDetails(
        failed_step=failed_step,
        error_category=type(exc).__name__,
        error_message=sanitize_error_message(str(exc)),
        retry_attempts=retry_attempts,
        final_status="FAILED",
    )

    report = PipelineExecutionReport(
        status="FAILED",
        started_at=str(
            (extract_meta or {}).get("started_at", datetime.now(timezone.utc).isoformat())
        ),
        ended_at=datetime.now(timezone.utc).isoformat(),
        total_duration_seconds=round(sum(step_durations.values()), 6),
        step_durations_seconds=step_durations,
        record_counts={
            "movies": {
                "extracted": int((extract_meta or {}).get("movies_extracted", 0)),
                "invalid": int((pre_validate_meta or {}).get("movies_invalid", 0)),
                "transformed": int((transform_meta or {}).get("movies_transformed", 0)),
                "inserted": 0,
                "skipped": 0,
                "db_total": 0,
            },
            "ratings": {
                "extracted": int((extract_meta or {}).get("ratings_extracted", 0)),
                "invalid": int((pre_validate_meta or {}).get("ratings_invalid", 0)),
                "transformed": int((transform_meta or {}).get("ratings_transformed", 0)),
                "inserted": 0,
                "skipped": 0,
                "db_total": 0,
            },
        },
        data_quality_status=str((pre_validate_meta or {}).get("overall_status", "FAIL")),
        data_quality_warnings=int((pre_validate_meta or {}).get("warnings_count", 0)),
        load_attempts=retry_attempts + 1 if failed_step == "load" else 0,
        retry_attempts=retry_attempts,
        failure=failure_details,
    )

    try:
        return export_execution_report(report, output_path=effective_config.execution_report_file)
    except Exception:
        logger.warning(
            "Could not export Airflow failure execution report to %s.",
            effective_config.execution_report_file,
            exc_info=True,
        )
        return None
