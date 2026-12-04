"""End-to-end pipeline orchestration tests using temp CSVs and mocked DB engines."""

import json
import logging
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from src.config import PipelineConfig
from src.data_quality import DataQualityError
from src.main import run_pipeline
from tests.test_load import _build_stateful_load_engine


def test_run_pipeline_end_to_end_with_dirty_data_and_rerun(tmp_path: Path) -> None:
    """run_pipeline tracks extracted/invalid/transformed/loaded counts and stays idempotent."""
    movies_csv = tmp_path / "movies.csv"
    ratings_csv = tmp_path / "ratings.csv"
    log_file = tmp_path / "logs" / "pipeline.log"
    report_file = tmp_path / "reports" / "data_quality_report.json"
    exec_report_file = tmp_path / "reports" / "pipeline_execution_report.json"

    # 4 extracted movies -> 1 invalid (empty title) -> 3 valid
    pd.DataFrame(
        {
            "movieId": [1, 2, 3, 4],
            "title": ["Toy Story (1995)", "Jumanji (1995)", "Heat (1995)", "   "],
            "genres": ["Animation|Comedy", "Adventure", None, "Drama"],
        }
    ).to_csv(movies_csv, index=False)

    # 4 extracted ratings -> 1 orphan (movieId=4 was dropped) -> 3 valid
    pd.DataFrame(
        {
            "userId": [1, 1, 2, 3],
            "movieId": [1, 2, 3, 4],
            "rating": [4.0, 3.5, 5.0, 4.0],
            "timestamp": [964982703, 964981247, 964982224, 964983000],
        }
    ).to_csv(ratings_csv, index=False)

    cfg = PipelineConfig(
        movies_file=movies_csv,
        ratings_file=ratings_csv,
        log_file=log_file,
        quality_report_file=report_file,
        execution_report_file=exec_report_file,
    )
    stateful_engine = _build_stateful_load_engine()

    def _fake_to_sql(self: pd.DataFrame, name: str, con: object, **kwargs: object) -> None:
        con.stage_frame(name, self)  # type: ignore[attr-defined]

    try:
        with patch.object(pd.DataFrame, "to_sql", new=_fake_to_sql):
            run_1 = run_pipeline(config=cfg, db_engine=stateful_engine, configure_logging=True)
            run_2 = run_pipeline(config=cfg, db_engine=stateful_engine, configure_logging=False)
    finally:
        # Close file handlers created by setup_logging so tmp_path cleans up cleanly on Windows
        for handler in logging.getLogger().handlers[:]:
            handler.close()
            logging.getLogger().removeHandler(handler)

    assert run_1["status"] == "SUCCESS"
    assert run_1["data_quality_status"] == "PASS_WITH_WARNINGS"
    assert run_1["movies_extracted"] == 4
    assert run_1["movies_invalid"] == 1
    assert run_1["movies_transformed"] == 3
    assert run_1["ratings_extracted"] == 4
    assert run_1["ratings_invalid"] == 1
    assert run_1["ratings_transformed"] == 3
    assert run_1["movies_inserted"] == 3
    assert run_1["ratings_inserted"] == 3
    assert run_1["total_movies"] == 3
    assert run_1["total_ratings"] == 3
    assert log_file.exists()
    assert "PIPELINE COMPLETED SUCCESSFULLY" in log_file.read_text(encoding="utf-8")

    assert report_file.exists()
    report_payload = json.loads(report_file.read_text(encoding="utf-8"))
    assert report_payload["stage_counts"]["ratings"]["inserted"] == 0  # updated by run_2
    assert report_payload["stage_counts"]["ratings"]["db_total"] == 3

    assert run_2["movies_inserted"] == 0
    assert run_2["movies_skipped"] == 3
    assert run_2["ratings_inserted"] == 0
    assert run_2["ratings_skipped"] == 3
    assert run_2["total_movies"] == 3
    assert run_2["total_ratings"] == 3
    assert exec_report_file.exists()


def test_run_pipeline_stops_on_blocking_data_quality_error(tmp_path: Path) -> None:
    """Missing required column stops pipeline with DataQualityError before DB load."""
    movies_csv = tmp_path / "movies.csv"
    ratings_csv = tmp_path / "ratings.csv"
    pd.DataFrame({"movieId": [1], "title": ["Toy Story"]}).to_csv(movies_csv, index=False)
    pd.DataFrame(
        {"userId": [1], "movieId": [1], "rating": [4.0], "timestamp": [1000]}
    ).to_csv(ratings_csv, index=False)

    cfg = PipelineConfig(
        movies_file=movies_csv,
        ratings_file=ratings_csv,
        log_file=tmp_path / "pipeline.log",
        quality_report_file=tmp_path / "reports" / "dq.json",
        execution_report_file=tmp_path / "reports" / "exec.json",
    )

    with pytest.raises(DataQualityError, match="Missing required columns"):
        run_pipeline(config=cfg, configure_logging=False)


def test_run_pipeline_missing_source_file_raises(tmp_path: Path) -> None:
    """Missing source CSV causes run_pipeline to fail cleanly before DB loading."""
    cfg = PipelineConfig(
        movies_file=tmp_path / "missing_movies.csv",
        ratings_file=tmp_path / "missing_ratings.csv",
        log_file=tmp_path / "pipeline.log",
        quality_report_file=tmp_path / "reports" / "dq.json",
        execution_report_file=tmp_path / "reports" / "exec.json",
    )

    with pytest.raises(FileNotFoundError):
        run_pipeline(config=cfg, configure_logging=False)
