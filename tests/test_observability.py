"""Tests for Phase 5 execution tracking, JSON reporting, retries, and docs."""

from contextlib import contextmanager
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import psycopg2
import pytest
from sqlalchemy.exc import (
    DataError,
    DisconnectionError,
    IntegrityError,
    OperationalError,
    ProgrammingError,
    TimeoutError as SQLAlchemyTimeoutError,
)

from src.config import BASE_DIR, PipelineConfig
from src.load import is_transient_db_error, load_data
from src.main import run_pipeline
from src.observability import sanitize_error_message
from tests.test_load import _build_stateful_load_engine


def _make_op_error(message: str = "connection to server failed", pgcode: str | None = None) -> OperationalError:
    """Create a realistic SQLAlchemy OperationalError with optional pgcode."""
    orig = psycopg2.OperationalError(message)
    if pgcode is not None:
        # psycopg2 exposes pgcode as a read-only C attribute on real errors; wrap in simple object
        class _FakeOrig(Exception):
            def __init__(self, msg: str, code: str) -> None:
                super().__init__(msg)
                self.pgcode = code

        return OperationalError("SELECT 1", {}, _FakeOrig(message, pgcode))
    return OperationalError("SELECT 1", {}, orig)


def test_sanitize_error_message_redacts_credentials() -> None:
    """Passwords and DSN URIs are masked before logging or writing reports."""
    raw = "postgresql+psycopg2://postgres:TopSecret99@localhost:5432/db password='MySecret!'"
    cleaned = sanitize_error_message(raw)
    assert "TopSecret99" not in cleaned
    assert "MySecret!" not in cleaned
    assert "postgres:***@localhost" in cleaned
    assert "password=***" in cleaned


def test_transient_vs_permanent_db_error_classification() -> None:
    """Only genuine transient DB connectivity errors are classified as retryable."""
    assert is_transient_db_error(_make_op_error("server closed the connection unexpectedly"))
    assert is_transient_db_error(_make_op_error("deadlock detected", pgcode="40P01"))
    assert is_transient_db_error(DisconnectionError("connection invalidated"))
    assert is_transient_db_error(SQLAlchemyTimeoutError("QueuePool limit overflow"))

    # Permanent DB/auth/SQL errors must NOT retry
    assert not is_transient_db_error(
        _make_op_error("password authentication failed for user postgres", pgcode="28P01")
    )
    assert not is_transient_db_error(_make_op_error('database "missing" does not exist', pgcode="3D000"))
    assert not is_transient_db_error(IntegrityError("INSERT", {}, Exception("duplicate key")))
    assert not is_transient_db_error(ProgrammingError("SELECT", {}, Exception("syntax error")))
    assert not is_transient_db_error(DataError("INSERT", {}, Exception("numeric overflow")))

    # Arbitrary non-DB Python exceptions must NOT retry
    assert not is_transient_db_error(TimeoutError("unrelated HTTP timeout"))
    assert not is_transient_db_error(ConnectionError("unrelated socket failure"))
    assert not is_transient_db_error(ValueError("bad dataframe"))


def test_load_data_retries_transient_error_with_rollback_and_backoff(
    sample_movies_df: pd.DataFrame,
    sample_ratings_df: pd.DataFrame,
) -> None:
    """Transient DB failure rolls back failed transactions and succeeds on retry."""
    rollback_count = 0
    commit_count = 0
    attempt_calls = 0
    sleep_delays: list[float] = []

    class _RollbackTrackingConn:
        def execute(self, statement: object, *args: object, **kwargs: object) -> MagicMock:
            sql = str(statement)
            if attempt_calls <= 2 and "INSERT INTO movies" in sql:
                raise _make_op_error("server closed the connection unexpectedly")
            res = MagicMock()
            if "INSERT INTO movies" in sql:
                res.rowcount = 3
            elif "INSERT INTO ratings" in sql:
                res.rowcount = 3
            elif "SELECT COUNT(*)" in sql:
                res.scalar_one.return_value = 3
            return res

    engine = MagicMock()

    @contextmanager
    def _tracking_begin():
        nonlocal attempt_calls, rollback_count, commit_count
        attempt_calls += 1
        conn = _RollbackTrackingConn()
        try:
            yield conn
        except Exception:
            rollback_count += 1
            raise
        else:
            commit_count += 1

    engine.begin.side_effect = _tracking_begin
    tracker = {"attempts": 0}

    with patch.object(pd.DataFrame, "to_sql"):
        summary = load_data(
            sample_movies_df,
            sample_ratings_df,
            db_engine=engine,
            max_attempts=3,
            base_delay_seconds=1.0,
            max_delay_seconds=4.0,
            sleep_fn=sleep_delays.append,
            attempt_tracker=tracker,
        )

    assert attempt_calls == 3
    assert rollback_count == 2
    assert commit_count == 1
    assert sleep_delays == [1.0, 2.0]
    assert tracker["attempts"] == 3
    assert summary["load_attempts"] == 3
    assert summary["movies_inserted"] == 3
    assert summary["movies_skipped"] == 0


@pytest.mark.parametrize(
    "permanent_exc",
    [
        IntegrityError("INSERT", {}, Exception("fk violation")),
        ProgrammingError("SELECT", {}, Exception("bad sql")),
        TimeoutError("non-db python timeout"),
        ConnectionError("non-db python connection error"),
        _make_op_error("password authentication failed for user postgres", pgcode="28P01"),
    ],
)
def test_load_data_does_not_retry_permanent_or_non_db_errors(
    mock_db_engine: tuple[MagicMock, MagicMock],
    sample_movies_df: pd.DataFrame,
    sample_ratings_df: pd.DataFrame,
    permanent_exc: Exception,
) -> None:
    """Permanent SQL errors and non-DB errors fail immediately on attempt 1."""
    engine, conn = mock_db_engine
    conn.execute.side_effect = permanent_exc
    sleep_delays: list[float] = []
    tracker = {"attempts": 0}

    with pytest.raises(type(permanent_exc)):
        load_data(
            sample_movies_df,
            sample_ratings_df,
            db_engine=engine,
            max_attempts=3,
            sleep_fn=sleep_delays.append,
            attempt_tracker=tracker,
        )

    assert tracker["attempts"] == 1
    assert sleep_delays == []


def test_load_data_retry_exhaustion_raises_after_max_attempts(
    mock_db_engine: tuple[MagicMock, MagicMock],
    sample_movies_df: pd.DataFrame,
    sample_ratings_df: pd.DataFrame,
) -> None:
    """Exhausting all transient retry attempts re-raises OperationalError."""
    engine, conn = mock_db_engine
    conn.execute.side_effect = _make_op_error("connection refused")
    sleep_delays: list[float] = []
    tracker = {"attempts": 0}

    with pytest.raises(OperationalError):
        load_data(
            sample_movies_df,
            sample_ratings_df,
            db_engine=engine,
            max_attempts=3,
            base_delay_seconds=0.5,
            max_delay_seconds=0.75,
            sleep_fn=sleep_delays.append,
            attempt_tracker=tracker,
        )

    assert tracker["attempts"] == 3
    assert sleep_delays == [0.5, 0.75]


def test_execution_report_accuracy_and_skipped_stage_distinction(tmp_path: Path) -> None:
    """Execution report tracks timings, quality status, and stage-accurate skipped counts."""
    movies_csv = tmp_path / "movies.csv"
    ratings_csv = tmp_path / "ratings.csv"
    quality_report_file = tmp_path / "reports" / "data_quality_report.json"
    exec_report_file = tmp_path / "reports" / "pipeline_execution_report.json"

    # 4 extracted movies -> 1 invalid (empty title) -> 3 transformed
    pd.DataFrame(
        {
            "movieId": [1, 2, 3, 4],
            "title": ["Toy Story (1995)", "Jumanji (1995)", "Heat (1995)", "  "],
            "genres": ["Comedy", "Adventure", "Action", "Drama"],
        }
    ).to_csv(movies_csv, index=False)

    # 4 extracted ratings -> 1 orphan -> 3 transformed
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
        log_file=tmp_path / "logs" / "pipeline.log",
        quality_report_file=quality_report_file,
        execution_report_file=exec_report_file,
    )
    engine = _build_stateful_load_engine()

    def _fake_to_sql(self: pd.DataFrame, name: str, con: object, **kwargs: object) -> None:
        con.stage_frame(name, self)  # type: ignore[attr-defined]

    with patch.object(pd.DataFrame, "to_sql", new=_fake_to_sql):
        run_1 = run_pipeline(config=cfg, db_engine=engine, configure_logging=False)
        report_1 = json.loads(exec_report_file.read_text(encoding="utf-8"))

        # Second run: 3 transformed, 0 inserted, 3 skipped (NOT 4 extracted - 0 inserted!)
        run_2 = run_pipeline(config=cfg, db_engine=engine, configure_logging=False)
        report_2 = json.loads(exec_report_file.read_text(encoding="utf-8"))

    assert run_1["movies_skipped"] == 0
    assert run_1["ratings_skipped"] == 0
    assert run_1["total_duration_seconds"] >= 0.0
    assert set(run_1["step_durations_seconds"].keys()) == {
        "extract",
        "pre_quality_checks",
        "transform",
        "post_quality_checks",
        "load",
    }

    assert report_1["status"] == "SUCCESS"
    assert report_1["failure"] is None
    assert report_1["record_counts"]["movies"]["skipped"] == 0
    assert report_2["record_counts"]["movies"] == {
        "extracted": 4,
        "invalid": 1,
        "transformed": 3,
        "inserted": 0,
        "skipped": 3,
        "db_total": 3,
    }
    assert report_2["record_counts"]["ratings"] == {
        "extracted": 4,
        "invalid": 1,
        "transformed": 3,
        "inserted": 0,
        "skipped": 3,
        "db_total": 3,
    }


def test_run_pipeline_writes_failure_execution_report_and_reraises(
    tmp_path: Path,
    sample_csv_paths: tuple[Path, Path],
    mock_db_engine: tuple[MagicMock, MagicMock],
) -> None:
    """Failed load exports structured FAILED execution report and propagates original error."""
    movies_csv, ratings_csv = sample_csv_paths
    exec_report_file = tmp_path / "reports" / "pipeline_execution_report.json"
    engine, conn = mock_db_engine
    conn.execute.side_effect = _make_op_error(
        "postgresql+psycopg2://postgres:SecretPass@localhost:5432/db connection refused"
    )

    cfg = PipelineConfig(
        movies_file=movies_csv,
        ratings_file=ratings_csv,
        log_file=tmp_path / "logs" / "pipeline.log",
        quality_report_file=tmp_path / "reports" / "dq.json",
        execution_report_file=exec_report_file,
        db_retry_max_attempts=2,
        db_retry_base_delay_seconds=0.0,
        db_retry_max_delay_seconds=0.0,
    )

    with pytest.raises(OperationalError):
        run_pipeline(config=cfg, db_engine=engine, configure_logging=False)

    assert exec_report_file.exists()
    raw_json = exec_report_file.read_text(encoding="utf-8")
    assert "SecretPass" not in raw_json

    payload = json.loads(raw_json)
    assert payload["status"] == "FAILED"
    assert payload["load_attempts"] == 2
    assert payload["retry_attempts"] == 1
    assert payload["failure"]["failed_step"] == "load"
    assert payload["failure"]["error_category"] == "OperationalError"
    assert payload["failure"]["retry_attempts"] == 1
    assert payload["failure"]["final_status"] == "FAILED"
    assert "load" in payload["step_durations_seconds"]


def test_report_export_failure_never_hides_original_pipeline_exception(
    tmp_path: Path,
    sample_csv_paths: tuple[Path, Path],
    mock_db_engine: tuple[MagicMock, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If writing failure report fails, original pipeline exception still propagates."""
    movies_csv, ratings_csv = sample_csv_paths
    engine, conn = mock_db_engine
    conn.execute.side_effect = IntegrityError("INSERT", {}, Exception("original constraint failure"))

    monkeypatch.setattr(
        "src.main.export_execution_report",
        MagicMock(side_effect=PermissionError("disk read-only")),
    )

    cfg = PipelineConfig(
        movies_file=movies_csv,
        ratings_file=ratings_csv,
        log_file=tmp_path / "logs" / "pipeline.log",
        quality_report_file=tmp_path / "reports" / "dq.json",
        execution_report_file=tmp_path / "reports" / "exec.json",
    )

    with pytest.raises(IntegrityError, match="original constraint failure"):
        run_pipeline(config=cfg, db_engine=engine, configure_logging=False)


def test_incremental_loading_strategy_doc_exists_and_covers_key_topics() -> None:
    """docs/incremental_loading_strategy.md exists and documents required design sections."""
    doc_path = BASE_DIR / "docs" / "incremental_loading_strategy.md"
    assert doc_path.exists()
    content = doc_path.read_text(encoding="utf-8")

    for expected in (
        "High-Watermark",
        "Late-Arriving",
        "Limitations of the Current Schema",
        "Future Schema Changes",
        "rating_timestamp",
    ):
        assert expected in content
