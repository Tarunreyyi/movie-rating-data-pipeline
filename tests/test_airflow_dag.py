"""Tests for Apache Airflow DAG structure, task wrappers, failure callbacks, and Compose config."""

from datetime import timedelta
import importlib
import json
from pathlib import Path
import sys
import types
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from src.config import BASE_DIR, PipelineConfig
from src.pipeline_tasks import (
    stage_extract,
    stage_load,
    stage_post_validate,
    stage_pre_validate,
    stage_transform,
)
from tests.test_load import _build_stateful_load_engine


def _load_dag_module(monkeypatch: pytest.MonkeyPatch) -> types.ModuleType:
    """Import dags.movie_rating_pipeline_dag using real Airflow if available or a test stub."""
    try:
        import airflow  # type: ignore[import-not-found]  # noqa: F401
        if "dags.movie_rating_pipeline_dag" in sys.modules:
            return importlib.reload(sys.modules["dags.movie_rating_pipeline_dag"])
        return importlib.import_module("dags.movie_rating_pipeline_dag")
    except ImportError:
        pass

    _active_dag: list[object] = []

    class _StubDAG:
        def __init__(self, **kwargs: object) -> None:
            self.dag_id = kwargs["dag_id"]
            self.description = kwargs.get("description")
            self.default_args = kwargs.get("default_args", {})
            self.schedule = kwargs.get("schedule")
            self.start_date = kwargs.get("start_date")
            self.catchup = kwargs.get("catchup")
            self.max_active_runs = kwargs.get("max_active_runs")
            self.tags = kwargs.get("tags", [])
            self.task_dict: dict[str, _StubPythonOperator] = {}

        def __enter__(self) -> "_StubDAG":
            _active_dag.append(self)
            return self

        def __exit__(self, *args: object) -> None:
            _active_dag.pop()

        @property
        def tasks(self) -> list["_StubPythonOperator"]:
            return list(self.task_dict.values())

    class _StubPythonOperator:
        def __init__(self, task_id: str, python_callable: object, **kwargs: object) -> None:
            self.task_id = task_id
            self.python_callable = python_callable
            self.upstream_task_ids: set[str] = set()
            self.downstream_task_ids: set[str] = set()
            if _active_dag:
                dag = _active_dag[-1]
                assert isinstance(dag, _StubDAG)
                dag.task_dict[task_id] = self

        def __rshift__(self, other: "_StubPythonOperator") -> "_StubPythonOperator":
            self.downstream_task_ids.add(other.task_id)
            other.upstream_task_ids.add(self.task_id)
            return other

    airflow_mod = types.ModuleType("airflow")
    airflow_mod.DAG = _StubDAG  # type: ignore[attr-defined]
    operators_mod = types.ModuleType("airflow.operators")
    python_op_mod = types.ModuleType("airflow.operators.python")
    python_op_mod.PythonOperator = _StubPythonOperator  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "airflow", airflow_mod)
    monkeypatch.setitem(sys.modules, "airflow.operators", operators_mod)
    monkeypatch.setitem(sys.modules, "airflow.operators.python", python_op_mod)

    if "dags.movie_rating_pipeline_dag" in sys.modules:
        return importlib.reload(sys.modules["dags.movie_rating_pipeline_dag"])
    return importlib.import_module("dags.movie_rating_pipeline_dag")


def test_dag_structure_schedule_retries_and_dependencies(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DAG defines expected schedule, retries, callbacks, tasks, and dependency chain."""
    dag_module = _load_dag_module(monkeypatch)
    dag = dag_module.dag

    assert dag.dag_id == "movie_rating_pipeline"
    assert dag.schedule == "0 2 * * *"
    assert dag.catchup is False
    assert dag.max_active_runs == 1

    assert dag.default_args["retries"] == 2
    assert dag.default_args["retry_delay"] == timedelta(minutes=1)
    assert dag.default_args["retry_exponential_backoff"] is True
    assert callable(dag.default_args["on_failure_callback"])

    expected_order = ["extract", "pre_validate", "transform", "post_validate", "load"]
    assert [task.task_id for task in dag.tasks] == expected_order

    task_map = dag.task_dict
    assert task_map["extract"].downstream_task_ids == {"pre_validate"}
    assert task_map["pre_validate"].upstream_task_ids == {"extract"}
    assert task_map["pre_validate"].downstream_task_ids == {"transform"}
    assert task_map["transform"].upstream_task_ids == {"pre_validate"}
    assert task_map["transform"].downstream_task_ids == {"post_validate"}
    assert task_map["post_validate"].upstream_task_ids == {"transform"}
    assert task_map["post_validate"].downstream_task_ids == {"load"}
    assert task_map["load"].upstream_task_ids == {"post_validate"}


def test_airflow_stage_tasks_end_to_end_and_idempotent_rerun(tmp_path: Path) -> None:
    """Task stages pass only metadata/paths (no DataFrames) and stay idempotent on rerun."""
    movies_csv = tmp_path / "movies.csv"
    ratings_csv = tmp_path / "ratings.csv"
    staging_root = tmp_path / "staging"
    quality_file = tmp_path / "reports" / "data_quality_report.json"
    exec_file = tmp_path / "reports" / "pipeline_execution_report.json"

    pd.DataFrame(
        {
            "movieId": [1, 2, 3, 4],
            "title": ["Toy Story (1995)", "Jumanji (1995)", "Heat (1995)", "  "],
            "genres": ["Animation|Comedy", "Adventure", "Action", "Drama"],
        }
    ).to_csv(movies_csv, index=False)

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
        quality_report_file=quality_file,
        execution_report_file=exec_file,
    )
    engine = _build_stateful_load_engine()

    def _fake_to_sql(self: pd.DataFrame, name: str, con: object, **kwargs: object) -> None:
        con.stage_frame(name, self)  # type: ignore[attr-defined]

    def _run_all_stages(run_id: str) -> dict[str, object]:
        e_meta = stage_extract(run_id=run_id, config=cfg, staging_root=staging_root)
        pre_meta = stage_pre_validate(
            extract_meta=e_meta, run_id=run_id, config=cfg, staging_root=staging_root
        )
        t_meta = stage_transform(
            extract_meta=e_meta, run_id=run_id, config=cfg, staging_root=staging_root
        )
        post_meta = stage_post_validate(
            transform_meta=t_meta, pre_validate_meta=pre_meta, config=cfg
        )
        load_meta = stage_load(
            extract_meta=e_meta,
            pre_validate_meta=pre_meta,
            transform_meta=t_meta,
            post_validate_meta=post_meta,
            config=cfg,
            db_engine=engine,
        )
        for meta in (e_meta, pre_meta, t_meta, post_meta, load_meta):
            assert all(not isinstance(v, pd.DataFrame) for v in meta.values())
            json.dumps(meta)
        return load_meta

    with patch.object(pd.DataFrame, "to_sql", new=_fake_to_sql):
        first = _run_all_stages("manual__2026-12-04T02:00:00+00:00")
        second = _run_all_stages("manual__2026-12-04T03:00:00+00:00")

    assert first["movies_inserted"] == 3
    assert first["ratings_inserted"] == 3
    assert second["movies_inserted"] == 0
    assert second["movies_skipped"] == 3
    assert second["ratings_inserted"] == 0
    assert second["ratings_skipped"] == 3
    assert second["total_movies"] == 3
    assert second["total_ratings"] == 3

    exec_payload = json.loads(exec_file.read_text(encoding="utf-8"))
    assert exec_payload["status"] == "SUCCESS"
    assert exec_payload["record_counts"]["ratings"]["skipped"] == 3
    assert set(exec_payload["step_durations_seconds"].keys()) == {
        "extract",
        "pre_quality_checks",
        "transform",
        "post_quality_checks",
        "load",
    }


def test_airflow_failure_callback_writes_sanitized_report(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Airflow on_failure_callback exports FAILED execution report without credentials."""
    dag_module = _load_dag_module(monkeypatch)
    exec_file = tmp_path / "reports" / "pipeline_execution_report.json"

    fake_ti = MagicMock()
    fake_ti.task_id = "load"
    fake_ti.try_number = 3
    fake_ti.xcom_pull.side_effect = lambda task_ids: {
        "extract": {"started_at": "2026-12-04T02:00:00+00:00", "movies_extracted": 3, "ratings_extracted": 3, "duration_seconds": 0.1},
        "pre_validate": {"movies_invalid": 0, "ratings_invalid": 0, "overall_status": "PASS", "warnings_count": 0, "duration_seconds": 0.05},
        "transform": {"movies_transformed": 3, "ratings_transformed": 3, "duration_seconds": 0.05},
        "post_validate": {"duration_seconds": 0.02},
    }.get(task_ids)

    cfg = PipelineConfig(execution_report_file=exec_file)
    monkeypatch.setattr("src.pipeline_tasks.DEFAULT_PIPELINE_CONFIG", cfg)

    dag_module.on_task_failure(
        {
            "task_instance": fake_ti,
            "exception": RuntimeError("postgresql://postgres:HiddenPw@postgres:5432/db down"),
        }
    )

    assert exec_file.exists()
    raw = exec_file.read_text(encoding="utf-8")
    assert "HiddenPw" not in raw
    payload = json.loads(raw)
    assert payload["status"] == "FAILED"
    assert payload["failure"]["failed_step"] == "load"
    assert payload["failure"]["retry_attempts"] == 2


def test_dag_callables_dispatch_with_mocked_xcom(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    sample_csv_paths: tuple[Path, Path],
) -> None:
    """DAG PythonOperator callables wire context XComs cleanly to stage functions."""
    dag_module = _load_dag_module(monkeypatch)
    movies_csv, ratings_csv = sample_csv_paths
    cfg = PipelineConfig(
        movies_file=movies_csv,
        ratings_file=ratings_csv,
        quality_report_file=tmp_path / "reports" / "dq.json",
        execution_report_file=tmp_path / "reports" / "exec.json",
    )
    engine = _build_stateful_load_engine()

    monkeypatch.setattr("src.pipeline_tasks.DEFAULT_PIPELINE_CONFIG", cfg)
    monkeypatch.setattr("src.pipeline_tasks.DEFAULT_STAGING_ROOT", tmp_path / "staging")
    monkeypatch.setattr("src.load.get_engine", lambda *args, **kwargs: engine)

    xcom_store: dict[str, object] = {}
    ti = MagicMock()
    ti.xcom_pull.side_effect = lambda task_ids: xcom_store[task_ids]
    context = {"run_id": "test_run_1", "ti": ti}

    def _fake_to_sql(self: pd.DataFrame, name: str, con: object, **kwargs: object) -> None:
        con.stage_frame(name, self)  # type: ignore[attr-defined]

    with patch.object(pd.DataFrame, "to_sql", new=_fake_to_sql):
        for task_id in ("extract", "pre_validate", "transform", "post_validate", "load"):
            callable_fn = dag_module.dag.task_dict[task_id].python_callable
            xcom_store[task_id] = callable_fn(**context)

    load_result = xcom_store["load"]
    assert isinstance(load_result, dict)
    assert load_result["status"] == "SUCCESS"
    assert load_result["movies_inserted"] == 3
    assert load_result["ratings_inserted"] == 3


def test_docker_compose_airflow_isolation_and_config() -> None:
    """docker-compose.yml isolates Airflow metadata DB and preserves app PostgreSQL."""
    content = (BASE_DIR / "docker-compose.yml").read_text(encoding="utf-8")

    assert "apache/airflow:2.10.4-python3.12" in content
    assert "AIRFLOW__CORE__EXECUTOR: LocalExecutor" in content
    assert "airflow-postgres:" in content
    assert "airflow_postgres_data:/var/lib/postgresql/data" in content
    assert "airflow-webserver:" in content
    assert "airflow-scheduler:" in content
    assert "${AIRFLOW_WEB_PORT:-8080}:8080" in content
    assert "movie_rating_postgres_data:/var/lib/postgresql/data" in content
    assert "${DOCKER_DB_PORT:-5433}:5432" in content
