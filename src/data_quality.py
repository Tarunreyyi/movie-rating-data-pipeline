"""Reusable data quality validation checks and reporting for the Movie Rating pipeline."""

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import sys
from typing import Any

import pandas as pd

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if __package__ in (None, "") and _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.config import DEFAULT_PIPELINE_CONFIG, PipelineConfig
from src.transform import REQUIRED_MOVIE_COLUMNS, REQUIRED_RATING_COLUMNS

logger = logging.getLogger(__name__)


class DataQualityError(ValueError):
    """Raised when blocking data quality checks fail and the pipeline must stop."""


@dataclass(frozen=True)
class RuleResult:
    """Outcome of a single data quality validation rule."""

    rule_name: str
    dataset: str
    status: str  # "PASS", "WARN", or "FAIL"
    severity: str  # "error" or "warning"
    affected_count: int
    message: str


@dataclass
class DatasetQualityReport:
    """Data quality summary for a single dataset (movies or ratings)."""

    dataset: str
    total_rows_checked: int
    valid_records: int
    invalid_records: int
    duplicate_count: int
    missing_value_counts: dict[str, int]
    rules: list[RuleResult] = field(default_factory=list)
    status: str = "PASS"


@dataclass
class DataQualityReport:
    """Complete pipeline data quality report across extract, transform, and load stages."""

    generated_at: str
    overall_status: str
    movies: DatasetQualityReport
    ratings: DatasetQualityReport
    stage_counts: dict[str, dict[str, int]]
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Convert report dataclasses into a JSON-serializable dictionary."""
        return asdict(self)

    def format_summary(self) -> str:
        """Render a readable text summary for pipeline logs."""
        m_stage = self.stage_counts["movies"]
        r_stage = self.stage_counts["ratings"]
        lines = [
            "DATA QUALITY REPORT",
            f"Overall status: {self.overall_status}",
            (
                "Movies — checked: "
                f"{self.movies.total_rows_checked}, valid: {self.movies.valid_records}, "
                f"invalid: {self.movies.invalid_records}, duplicates: {self.movies.duplicate_count}, "
                f"extracted: {m_stage['extracted']}, transformed: {m_stage['transformed']}, "
                f"inserted: {m_stage['inserted']}, db_total: {m_stage['db_total']}"
            ),
            (
                "Ratings — checked: "
                f"{self.ratings.total_rows_checked}, valid: {self.ratings.valid_records}, "
                f"invalid: {self.ratings.invalid_records}, duplicates: {self.ratings.duplicate_count}, "
                f"extracted: {r_stage['extracted']}, transformed: {r_stage['transformed']}, "
                f"inserted: {r_stage['inserted']}, db_total: {r_stage['db_total']}"
            ),
            f"Warnings ({len(self.warnings)}): {self.warnings if self.warnings else 'None'}",
            f"Errors ({len(self.errors)}): {self.errors if self.errors else 'None'}",
        ]
        return "\n".join(lines)


def _positive_integer_mask(series: pd.Series) -> pd.Series:
    """Return boolean mask where values coerce to finite positive whole integers."""
    numeric = pd.to_numeric(series, errors="coerce")
    return numeric.notna() & (numeric > 0) & (numeric % 1 == 0)


def check_required_columns(
    dataframe: pd.DataFrame,
    required_columns: tuple[str, ...],
    dataset: str,
) -> RuleResult:
    """Validate that all required columns exist in the DataFrame."""
    missing = [col for col in required_columns if col not in dataframe.columns]
    if missing:
        return RuleResult(
            rule_name=f"{dataset}_required_columns",
            dataset=dataset,
            status="FAIL",
            severity="error",
            affected_count=len(missing),
            message=f"Missing required columns in {dataset}: {', '.join(missing)}",
        )
    return RuleResult(
        rule_name=f"{dataset}_required_columns",
        dataset=dataset,
        status="PASS",
        severity="error",
        affected_count=0,
        message=f"All required columns present in {dataset}.",
    )


def check_non_empty(dataframe: pd.DataFrame, dataset: str) -> RuleResult:
    """Validate that the DataFrame contains at least one row."""
    if dataframe.empty:
        return RuleResult(
            rule_name=f"{dataset}_non_empty",
            dataset=dataset,
            status="FAIL",
            severity="error",
            affected_count=1,
            message=f"{dataset.capitalize()} dataset is empty (0 rows).",
        )
    return RuleResult(
        rule_name=f"{dataset}_non_empty",
        dataset=dataset,
        status="PASS",
        severity="error",
        affected_count=0,
        message=f"{dataset.capitalize()} dataset is non-empty ({len(dataframe)} rows).",
    )


def check_row_count_threshold(
    row_count: int,
    min_rows: int,
    dataset: str,
) -> RuleResult:
    """Check whether valid row count meets the configured minimum threshold."""
    if row_count < min_rows:
        return RuleResult(
            rule_name=f"{dataset}_row_count_threshold",
            dataset=dataset,
            status="WARN",
            severity="warning",
            affected_count=min_rows - row_count,
            message=(
                f"{dataset.capitalize()} valid row count ({row_count}) is below "
                f"expected threshold ({min_rows})."
            ),
        )
    return RuleResult(
        rule_name=f"{dataset}_row_count_threshold",
        dataset=dataset,
        status="PASS",
        severity="warning",
        affected_count=0,
        message=(
            f"{dataset.capitalize()} valid row count ({row_count}) meets "
            f"threshold ({min_rows})."
        ),
    )


def compute_missing_value_counts(
    dataframe: pd.DataFrame,
    columns: tuple[str, ...],
) -> dict[str, int]:
    """Count missing/null values per column for all present columns."""
    return {
        col: int(dataframe[col].isna().sum())
        for col in columns
        if col in dataframe.columns
    }


def _derive_status(rules: list[RuleResult]) -> str:
    """Compute aggregate status from a list of RuleResult entries."""
    if any(rule.status == "FAIL" for rule in rules):
        return "FAIL"
    if any(rule.status == "WARN" for rule in rules):
        return "PASS_WITH_WARNINGS"
    return "PASS"


def _make_rule(
    rule_name: str,
    dataset: str,
    affected_count: int,
    warn_message: str,
    pass_message: str,
    severity: str = "warning",
) -> RuleResult:
    """Build a PASS/WARN/FAIL RuleResult from an affected row count."""
    if affected_count > 0:
        status = "FAIL" if severity == "error" else "WARN"
        message = f"{warn_message} (count={affected_count})"
    else:
        status = "PASS"
        message = pass_message
    return RuleResult(
        rule_name=rule_name,
        dataset=dataset,
        status=status,
        severity=severity,
        affected_count=affected_count,
        message=message,
    )


def validate_movies_dataset(
    movies_df: pd.DataFrame,
    min_rows: int = DEFAULT_PIPELINE_CONFIG.min_movies_count,
    check_threshold: bool = True,
) -> tuple[DatasetQualityReport, set[int]]:
    """Run all movie data quality checks and return (report, valid_movie_ids)."""
    total_rows = len(movies_df)
    missing_counts = compute_missing_value_counts(movies_df, REQUIRED_MOVIE_COLUMNS)

    col_rule = check_required_columns(movies_df, REQUIRED_MOVIE_COLUMNS, "movies")
    if col_rule.status == "FAIL":
        report = DatasetQualityReport(
            dataset="movies",
            total_rows_checked=total_rows,
            valid_records=0,
            invalid_records=total_rows,
            duplicate_count=0,
            missing_value_counts=missing_counts,
            rules=[col_rule],
            status="FAIL",
        )
        return report, set()

    empty_rule = check_non_empty(movies_df, "movies")
    if empty_rule.status == "FAIL":
        report = DatasetQualityReport(
            dataset="movies",
            total_rows_checked=0,
            valid_records=0,
            invalid_records=0,
            duplicate_count=0,
            missing_value_counts=missing_counts,
            rules=[col_rule, empty_rule],
            status="FAIL",
        )
        return report, set()

    missing_required_mask = movies_df["movieId"].isna() | movies_df["title"].isna()
    missing_required_count = int(missing_required_mask.sum())
    missing_genres_count = missing_counts.get("genres", 0)

    non_null_id_mask = movies_df["movieId"].notna()
    valid_id_mask = _positive_integer_mask(movies_df["movieId"])
    invalid_id_count = int((non_null_id_mask & ~valid_id_mask).sum())

    non_null_title_mask = movies_df["title"].notna()
    non_empty_title_mask = non_null_title_mask & (
        movies_df["title"].astype(str).str.strip() != ""
    )
    invalid_title_count = int((non_null_title_mask & ~non_empty_title_mask).sum())

    # Rows valid before deduplication match transform_movies() order
    field_valid_mask = valid_id_mask & non_empty_title_mask
    candidate_ids = pd.to_numeric(
        movies_df.loc[field_valid_mask, "movieId"],
        errors="coerce",
    ).astype("int64")
    dup_in_candidates = candidate_ids.duplicated(keep="first")
    duplicate_count = int(dup_in_candidates.sum())

    valid_ids_series = candidate_ids[~dup_in_candidates]
    valid_movie_ids = set(int(mid) for mid in valid_ids_series.tolist())
    valid_records = len(valid_ids_series)
    invalid_records = total_rows - valid_records

    rules = [
        col_rule,
        empty_rule,
        _make_rule(
            "movies_missing_required_fields",
            "movies",
            missing_required_count,
            "Movies contain missing movieId or title values",
            "No missing required movieId or title values.",
        ),
        _make_rule(
            "movies_missing_genres",
            "movies",
            missing_genres_count,
            "Movies contain missing genres (will default during transform)",
            "No missing movie genres.",
        ),
        _make_rule(
            "movies_positive_integer_ids",
            "movies",
            invalid_id_count,
            "Movies contain non-numeric, non-positive, or non-integer movieId values",
            "All movieId values are positive integers.",
        ),
        _make_rule(
            "movies_valid_titles",
            "movies",
            invalid_title_count,
            "Movies contain blank/whitespace-only titles",
            "All movie titles are non-empty.",
        ),
        _make_rule(
            "movies_duplicate_ids",
            "movies",
            duplicate_count,
            "Movies contain duplicate movieId records",
            "No duplicate movieId records found.",
        ),
    ]
    if check_threshold:
        rules.append(check_row_count_threshold(valid_records, min_rows, "movies"))

    report = DatasetQualityReport(
        dataset="movies",
        total_rows_checked=total_rows,
        valid_records=valid_records,
        invalid_records=invalid_records,
        duplicate_count=duplicate_count,
        missing_value_counts=missing_counts,
        rules=rules,
        status=_derive_status(rules),
    )
    return report, valid_movie_ids


def validate_ratings_dataset(
    ratings_df: pd.DataFrame,
    valid_movie_ids: set[int],
    min_rating: float = DEFAULT_PIPELINE_CONFIG.min_rating,
    max_rating: float = DEFAULT_PIPELINE_CONFIG.max_rating,
    min_rows: int = DEFAULT_PIPELINE_CONFIG.min_ratings_count,
    check_threshold: bool = True,
) -> DatasetQualityReport:
    """Run all rating data quality checks including referential integrity."""
    total_rows = len(ratings_df)
    missing_counts = compute_missing_value_counts(ratings_df, REQUIRED_RATING_COLUMNS)

    col_rule = check_required_columns(ratings_df, REQUIRED_RATING_COLUMNS, "ratings")
    if col_rule.status == "FAIL":
        return DatasetQualityReport(
            dataset="ratings",
            total_rows_checked=total_rows,
            valid_records=0,
            invalid_records=total_rows,
            duplicate_count=0,
            missing_value_counts=missing_counts,
            rules=[col_rule],
            status="FAIL",
        )

    empty_rule = check_non_empty(ratings_df, "ratings")
    if empty_rule.status == "FAIL":
        return DatasetQualityReport(
            dataset="ratings",
            total_rows_checked=0,
            valid_records=0,
            invalid_records=0,
            duplicate_count=0,
            missing_value_counts=missing_counts,
            rules=[col_rule, empty_rule],
            status="FAIL",
        )

    required_cols = list(REQUIRED_RATING_COLUMNS)
    missing_row_mask = ratings_df[required_cols].isna().any(axis=1)
    missing_row_count = int(missing_row_mask.sum())

    non_null_user = ratings_df["userId"].notna()
    non_null_movie = ratings_df["movieId"].notna()
    valid_user_mask = _positive_integer_mask(ratings_df["userId"])
    valid_movie_id_mask = _positive_integer_mask(ratings_df["movieId"])
    invalid_id_count = int(
        ((non_null_user & ~valid_user_mask) | (non_null_movie & ~valid_movie_id_mask)).sum()
    )

    non_null_rating = ratings_df["rating"].notna()
    numeric_rating = pd.to_numeric(ratings_df["rating"], errors="coerce")
    valid_rating_mask = (
        numeric_rating.notna()
        & (numeric_rating >= min_rating)
        & (numeric_rating <= max_rating)
    )
    invalid_rating_count = int((non_null_rating & ~valid_rating_mask).sum())

    non_null_ts = ratings_df["timestamp"].notna()
    valid_ts_mask = _positive_integer_mask(ratings_df["timestamp"])
    invalid_ts_count = int((non_null_ts & ~valid_ts_mask).sum())

    # Evaluate duplicates and referential integrity in the same order as transform_ratings()
    field_valid_mask = (
        ~missing_row_mask
        & valid_user_mask
        & valid_movie_id_mask
        & valid_rating_mask
        & valid_ts_mask
    )
    candidates = pd.DataFrame(
        {
            "userId": pd.to_numeric(ratings_df.loc[field_valid_mask, "userId"]).astype("int64"),
            "movieId": pd.to_numeric(ratings_df.loc[field_valid_mask, "movieId"]).astype("int64"),
            "rating": numeric_rating.loc[field_valid_mask],
            "timestamp": pd.to_numeric(ratings_df.loc[field_valid_mask, "timestamp"]).astype("int64"),
        }
    )
    dup_mask = candidates.duplicated(keep="first")
    duplicate_count = int(dup_mask.sum())
    deduped = candidates[~dup_mask]

    orphan_mask = ~deduped["movieId"].isin(valid_movie_ids)
    orphan_count = int(orphan_mask.sum())

    valid_records = int((~orphan_mask).sum())
    invalid_records = total_rows - valid_records

    rules = [
        col_rule,
        empty_rule,
        _make_rule(
            "ratings_missing_values",
            "ratings",
            missing_row_count,
            "Ratings contain missing values in required columns",
            "No missing values in required rating columns.",
        ),
        _make_rule(
            "ratings_positive_integer_ids",
            "ratings",
            invalid_id_count,
            "Ratings contain non-numeric, non-positive, or non-integer userId/movieId values",
            "All userId and movieId values are positive integers.",
        ),
        _make_rule(
            "ratings_rating_range",
            "ratings",
            invalid_rating_count,
            f"Ratings contain values outside [{min_rating}, {max_rating}] or non-numeric",
            f"All ratings fall within [{min_rating}, {max_rating}].",
        ),
        _make_rule(
            "ratings_positive_integer_timestamps",
            "ratings",
            invalid_ts_count,
            "Ratings contain non-numeric, non-positive, or non-integer timestamps",
            "All rating timestamps are positive integers.",
        ),
        _make_rule(
            "ratings_duplicate_records",
            "ratings",
            duplicate_count,
            "Ratings contain exact duplicate records",
            "No duplicate rating records found.",
        ),
        _make_rule(
            "ratings_referential_integrity",
            "ratings",
            orphan_count,
            "Ratings reference movieId values not present in valid movies",
            "All ratings reference valid movies.",
        ),
    ]
    if check_threshold:
        rules.append(check_row_count_threshold(valid_records, min_rows, "ratings"))

    return DatasetQualityReport(
        dataset="ratings",
        total_rows_checked=total_rows,
        valid_records=valid_records,
        invalid_records=invalid_records,
        duplicate_count=duplicate_count,
        missing_value_counts=missing_counts,
        rules=rules,
        status=_derive_status(rules),
    )


def _collect_messages(
    movies_report: DatasetQualityReport,
    ratings_report: DatasetQualityReport,
) -> tuple[list[str], list[str]]:
    """Separate rule results into warning and blocking error messages."""
    warnings: list[str] = []
    errors: list[str] = []
    for rule in [*movies_report.rules, *ratings_report.rules]:
        if rule.status == "WARN":
            warnings.append(rule.message)
        elif rule.status == "FAIL":
            errors.append(rule.message)
    return warnings, errors


def _overall_status(warnings: list[str], errors: list[str]) -> str:
    if errors:
        return "FAIL"
    if warnings:
        return "PASS_WITH_WARNINGS"
    return "PASS"


def run_pre_load_quality_checks(
    raw_movies_df: pd.DataFrame,
    raw_ratings_df: pd.DataFrame,
    config: PipelineConfig = DEFAULT_PIPELINE_CONFIG,
) -> DataQualityReport:
    """Validate raw extracted datasets before transformation and raise on blocking errors."""
    movies_report, valid_movie_ids = validate_movies_dataset(
        raw_movies_df,
        min_rows=config.min_movies_count,
        check_threshold=True,
    )
    ratings_report = validate_ratings_dataset(
        raw_ratings_df,
        valid_movie_ids=valid_movie_ids,
        min_rating=config.min_rating,
        max_rating=config.max_rating,
        min_rows=config.min_ratings_count,
        check_threshold=True,
    )

    warnings, errors = _collect_messages(movies_report, ratings_report)
    report = DataQualityReport(
        generated_at=datetime.now(timezone.utc).isoformat(),
        overall_status=_overall_status(warnings, errors),
        movies=movies_report,
        ratings=ratings_report,
        stage_counts={
            "movies": {
                "extracted": len(raw_movies_df),
                "invalid": movies_report.invalid_records,
                "transformed": 0,
                "inserted": 0,
                "db_total": 0,
            },
            "ratings": {
                "extracted": len(raw_ratings_df),
                "invalid": ratings_report.invalid_records,
                "transformed": 0,
                "inserted": 0,
                "db_total": 0,
            },
        },
        warnings=warnings,
        errors=errors,
    )

    for warning in warnings:
        logger.warning("Data quality warning: %s", warning)
    for error in errors:
        logger.error("Data quality error: %s", error)

    if errors:
        raise DataQualityError("; ".join(errors))

    return report


def verify_transformed_data_quality(
    clean_movies_df: pd.DataFrame,
    clean_ratings_df: pd.DataFrame,
    report: DataQualityReport,
    config: PipelineConfig = DEFAULT_PIPELINE_CONFIG,
) -> DataQualityReport:
    """Verify transformed datasets contain zero invalid rows before loading."""
    post_movies, valid_movie_ids = validate_movies_dataset(
        clean_movies_df,
        min_rows=config.min_movies_count,
        check_threshold=False,
    )
    post_ratings = validate_ratings_dataset(
        clean_ratings_df,
        valid_movie_ids=valid_movie_ids,
        min_rating=config.min_rating,
        max_rating=config.max_rating,
        min_rows=config.min_ratings_count,
        check_threshold=False,
    )

    report.stage_counts["movies"]["transformed"] = len(clean_movies_df)
    report.stage_counts["ratings"]["transformed"] = len(clean_ratings_df)

    post_errors: list[str] = []
    for rule in [*post_movies.rules, *post_ratings.rules]:
        if rule.status == "FAIL":
            post_errors.append(f"Post-transform check failed: {rule.message}")

    if post_movies.invalid_records > 0:
        post_errors.append(
            f"Post-transform movies still contain {post_movies.invalid_records} invalid records."
        )
    if post_ratings.invalid_records > 0:
        post_errors.append(
            f"Post-transform ratings still contain {post_ratings.invalid_records} invalid records."
        )

    if post_errors:
        report.errors.extend(post_errors)
        report.overall_status = "FAIL"
        for err in post_errors:
            logger.error("Data quality error: %s", err)
        raise DataQualityError("; ".join(post_errors))

    return report


def attach_load_metrics_to_report(
    report: DataQualityReport,
    load_summary: dict[str, int],
) -> DataQualityReport:
    """Attach database load counts to an existing DataQualityReport."""
    report.stage_counts["movies"]["inserted"] = int(load_summary["movies_inserted"])
    report.stage_counts["movies"]["db_total"] = int(load_summary["total_movies"])
    report.stage_counts["ratings"]["inserted"] = int(load_summary["ratings_inserted"])
    report.stage_counts["ratings"]["db_total"] = int(load_summary["total_ratings"])
    return report


def export_quality_report(
    report: DataQualityReport,
    output_path: Path | None = None,
) -> Path:
    """Export the DataQualityReport as a JSON file containing only aggregate metrics."""
    target_path = output_path or DEFAULT_PIPELINE_CONFIG.quality_report_file
    target_path.parent.mkdir(parents=True, exist_ok=True)
    target_path.write_text(
        json.dumps(report.to_dict(), indent=2),
        encoding="utf-8",
    )
    logger.info("Data quality report exported to %s", target_path)
    return target_path
