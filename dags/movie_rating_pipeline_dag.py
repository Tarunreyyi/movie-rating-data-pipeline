"""Apache Airflow DAG orchestrating the Movie Rating Data Pipeline."""

from datetime import datetime, timedelta, timezone
import logging
from pathlib import Path
import sys
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path and (_REPO_ROOT / "src").exists():
    sys.path.insert(0, str(_REPO_ROOT))

from src.pipeline_tasks import (
    record_airflow_task_failure,
    stage_extract,
    stage_load,
    stage_post_validate,
    stage_pre_validate,
    stage_transform,
)

logger = logging.getLogger(__name__)


def on_task_failure(context: dict[str, Any]) -> None:
    """Record structured failure metadata when an Airflow task fails."""
    task_instance = context.get("task_instance")
    exc = context.get("exception") or RuntimeError("Unknown Airflow task failure")
    task_id = getattr(task_instance, "task_id", "unknown")
    try_number = int(getattr(task_instance, "try_number", 1) or 1)
    retry_attempts = max(0, try_number - 1)

    extract_meta = task_instance.xcom_pull(task_ids="extract") if task_instance else None
    pre_meta = task_instance.xcom_pull(task_ids="pre_validate") if task_instance else None
    transform_meta = task_instance.xcom_pull(task_ids="transform") if task_instance else None
    post_meta = task_instance.xcom_pull(task_ids="post_validate") if task_instance else None

    logger.error(
        "Airflow task '%s' failed (%s) after %s retries.",
        task_id,
        type(exc).__name__,
        retry_attempts,
    )
    record_airflow_task_failure(
        failed_step=task_id,
        exc=exc,
        extract_meta=extract_meta,
        pre_validate_meta=pre_meta,
        transform_meta=transform_meta,
        post_validate_meta=post_meta,
        retry_attempts=retry_attempts,
    )


def _run_extract(**context: Any) -> dict[str, Any]:
    return stage_extract(run_id=str(context["run_id"]))


def _run_pre_validate(**context: Any) -> dict[str, Any]:
    ti = context["ti"]
    extract_meta = ti.xcom_pull(task_ids="extract")
    return stage_pre_validate(extract_meta=extract_meta, run_id=str(context["run_id"]))


def _run_transform(**context: Any) -> dict[str, Any]:
    ti = context["ti"]
    extract_meta = ti.xcom_pull(task_ids="extract")
    return stage_transform(extract_meta=extract_meta, run_id=str(context["run_id"]))


def _run_post_validate(**context: Any) -> dict[str, Any]:
    ti = context["ti"]
    transform_meta = ti.xcom_pull(task_ids="transform")
    pre_meta = ti.xcom_pull(task_ids="pre_validate")
    return stage_post_validate(transform_meta=transform_meta, pre_validate_meta=pre_meta)


def _run_load(**context: Any) -> dict[str, Any]:
    ti = context["ti"]
    extract_meta = ti.xcom_pull(task_ids="extract")
    pre_meta = ti.xcom_pull(task_ids="pre_validate")
    transform_meta = ti.xcom_pull(task_ids="transform")
    post_meta = ti.xcom_pull(task_ids="post_validate")
    return stage_load(
        extract_meta=extract_meta,
        pre_validate_meta=pre_meta,
        transform_meta=transform_meta,
        post_validate_meta=post_meta,
    )


DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_task_failure,
}


with DAG(
    dag_id="movie_rating_pipeline",
    description="Orchestrate MovieLens CSV extraction, quality validation, transformation, and idempotent PostgreSQL loading.",
    default_args=DEFAULT_ARGS,
    schedule="0 2 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["movielens", "etl", "postgresql", "data-quality"],
) as dag:
    extract_task = PythonOperator(
        task_id="extract",
        python_callable=_run_extract,
    )

    pre_validate_task = PythonOperator(
        task_id="pre_validate",
        python_callable=_run_pre_validate,
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=_run_transform,
    )

    post_validate_task = PythonOperator(
        task_id="post_validate",
        python_callable=_run_post_validate,
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=_run_load,
    )

    extract_task >> pre_validate_task >> transform_task >> post_validate_task >> load_task
