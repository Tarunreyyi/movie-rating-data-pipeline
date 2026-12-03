"""Tests for reusable data quality validation checks and report generation."""

import json
from pathlib import Path

import pandas as pd
import pytest

from src.config import PipelineConfig
from src.data_quality import (
    DataQualityError,
    attach_load_metrics_to_report,
    export_quality_report,
    run_pre_load_quality_checks,
    validate_movies_dataset,
    validate_ratings_dataset,
    verify_transformed_data_quality,
)
from src.extract import extract_data
from src.transform import transform_data


def test_validate_movies_clean_dataset(sample_movies_df: pd.DataFrame) -> None:
    """Valid movies dataset passes all rules with zero invalid records."""
    report, valid_ids = validate_movies_dataset(sample_movies_df, min_rows=3)

    assert report.status == "PASS"
    assert report.total_rows_checked == 3
    assert report.valid_records == 3
    assert report.invalid_records == 0
    assert report.duplicate_count == 0
    assert report.missing_value_counts == {"movieId": 0, "title": 0, "genres": 0}
    assert valid_ids == {1, 2, 3}


def test_validate_movies_detects_missing_duplicates_invalid_ids_and_titles() -> None:
    """Movies validator accurately counts missing values, bad IDs, blank titles, and duplicates."""
    dirty_movies = pd.DataFrame(
        {
            "movieId": [1, 1, None, -5, 2.5, "bad", 2, 3],
            "title": ["Toy Story", "Dup", "NoID", "Neg", "Float", "Text", "   ", "Heat"],
            "genres": ["Comedy", "Comedy", "Drama", "Action", "Drama", "Drama", "Drama", None],
        }
    )

    report, valid_ids = validate_movies_dataset(dirty_movies, min_rows=1)

    assert report.status == "PASS_WITH_WARNINGS"
    assert report.total_rows_checked == 8
    assert report.valid_records == 2  # movieId 1 (first) and 3
    assert report.invalid_records == 6
    assert report.duplicate_count == 1
    assert report.missing_value_counts == {"movieId": 1, "title": 0, "genres": 1}
    assert valid_ids == {1, 3}

    rule_map = {rule.rule_name: rule for rule in report.rules}
    assert rule_map["movies_missing_required_fields"].affected_count == 1
    assert rule_map["movies_missing_genres"].affected_count == 1
    assert rule_map["movies_positive_integer_ids"].affected_count == 3
    assert rule_map["movies_valid_titles"].affected_count == 1
    assert rule_map["movies_duplicate_ids"].affected_count == 1


def test_validate_ratings_detects_all_rule_violations() -> None:
    """Ratings validator checks nulls, IDs, range, timestamps, duplicates, and orphans."""
    dirty_ratings = pd.DataFrame(
        {
            "userId": [1, 1, None, 0, 2, 3, 4],
            "movieId": [1, 1, 1, 1, 1, 1, 999],
            "rating": [4.0, 4.0, 3.0, 4.0, 5.5, 3.5, 4.0],
            "timestamp": [1000, 1000, 1000, 1000, 1000, -50, 1000],
        }
    )

    report = validate_ratings_dataset(dirty_ratings, valid_movie_ids={1}, min_rows=1)

    assert report.status == "PASS_WITH_WARNINGS"
    assert report.total_rows_checked == 7
    assert report.valid_records == 1
    assert report.invalid_records == 6
    assert report.duplicate_count == 1
    assert report.missing_value_counts["userId"] == 1

    rule_map = {rule.rule_name: rule for rule in report.rules}
    assert rule_map["ratings_missing_values"].affected_count == 1
    assert rule_map["ratings_positive_integer_ids"].affected_count == 1
    assert rule_map["ratings_rating_range"].affected_count == 1
    assert rule_map["ratings_positive_integer_timestamps"].affected_count == 1
    assert rule_map["ratings_duplicate_records"].affected_count == 1
    assert rule_map["ratings_referential_integrity"].affected_count == 1


def test_validate_blocks_missing_required_columns_and_empty_datasets(
    sample_movies_df: pd.DataFrame,
    sample_ratings_df: pd.DataFrame,
) -> None:
    """Missing required columns or empty datasets fail with DataQualityError."""
    with pytest.raises(DataQualityError, match="Missing required columns"):
        run_pre_load_quality_checks(
            sample_movies_df.drop(columns=["title"]),
            sample_ratings_df,
        )

    empty_ratings = pd.DataFrame(columns=["userId", "movieId", "rating", "timestamp"])
    with pytest.raises(DataQualityError, match="empty"):
        run_pre_load_quality_checks(sample_movies_df, empty_ratings)


def test_configurable_row_count_thresholds_emit_warnings(
    sample_movies_df: pd.DataFrame,
    sample_ratings_df: pd.DataFrame,
) -> None:
    """Row counts below configured thresholds produce warnings without stopping pipeline."""
    cfg = PipelineConfig(min_movies_count=10, min_ratings_count=20)
    report = run_pre_load_quality_checks(sample_movies_df, sample_ratings_df, config=cfg)

    assert report.overall_status == "PASS_WITH_WARNINGS"
    assert len(report.warnings) == 2
    assert any("Movies valid row count (3)" in w for w in report.warnings)
    assert any("Ratings valid row count (3)" in w for w in report.warnings)
    assert report.errors == []


def test_post_transform_check_blocks_when_zero_valid_rows_remain() -> None:
    """If all extracted rows are invalid and 0 remain after transform, pipeline stops."""
    bad_movies = pd.DataFrame({"movieId": [-1], "title": ["Bad"], "genres": ["Drama"]})
    bad_ratings = pd.DataFrame(
        {"userId": [1], "movieId": [-1], "rating": [4.0], "timestamp": [1000]}
    )

    report = run_pre_load_quality_checks(bad_movies, bad_ratings)
    assert report.overall_status == "PASS_WITH_WARNINGS"

    clean_movies, clean_ratings = transform_data(bad_movies, bad_ratings)
    with pytest.raises(DataQualityError, match="empty"):
        verify_transformed_data_quality(clean_movies, clean_ratings, report)
    assert report.overall_status == "FAIL"


def test_quality_report_tracks_stages_and_exports_json_without_secrets(
    tmp_path: Path,
    sample_movies_df: pd.DataFrame,
    sample_ratings_df: pd.DataFrame,
) -> None:
    """Report separates extracted, invalid, transformed, and loaded counts and exports JSON."""
    raw_movies = pd.concat(
        [
            sample_movies_df,
            pd.DataFrame({"movieId": [-9], "title": ["Invalid"], "genres": ["Drama"]}),
        ],
        ignore_index=True,
    )
    raw_ratings = pd.concat(
        [
            sample_ratings_df,
            pd.DataFrame({"userId": [9], "movieId": [999], "rating": [4.0], "timestamp": [1000]}),
        ],
        ignore_index=True,
    )

    report = run_pre_load_quality_checks(raw_movies, raw_ratings)
    clean_movies, clean_ratings = transform_data(raw_movies, raw_ratings)
    verify_transformed_data_quality(clean_movies, clean_ratings, report)
    attach_load_metrics_to_report(
        report,
        {
            "movies_inserted": 3,
            "ratings_inserted": 3,
            "total_movies": 3,
            "total_ratings": 3,
        },
    )

    out_path = export_quality_report(report, output_path=tmp_path / "reports" / "dq.json")
    assert out_path.exists()

    payload = json.loads(out_path.read_text(encoding="utf-8"))
    assert payload["overall_status"] == "PASS_WITH_WARNINGS"
    assert payload["stage_counts"]["movies"] == {
        "extracted": 4,
        "invalid": 1,
        "transformed": 3,
        "inserted": 3,
        "db_total": 3,
    }
    assert payload["stage_counts"]["ratings"] == {
        "extracted": 4,
        "invalid": 1,
        "transformed": 3,
        "inserted": 3,
        "db_total": 3,
    }
    assert "DB_PASSWORD" not in out_path.read_text(encoding="utf-8")
    assert "DATA QUALITY REPORT" in report.format_summary()


def test_real_movielens_dataset_passes_data_quality_checks() -> None:
    """Repository MovieLens dataset passes all data quality rules cleanly."""
    raw_movies, raw_ratings = extract_data()
    cfg = PipelineConfig(min_movies_count=9742, min_ratings_count=100836)
    report = run_pre_load_quality_checks(raw_movies, raw_ratings, config=cfg)

    assert report.overall_status == "PASS"
    assert report.movies.valid_records == 9742
    assert report.movies.invalid_records == 0
    assert report.ratings.valid_records == 100836
    assert report.ratings.invalid_records == 0
    assert report.warnings == []
    assert report.errors == []
