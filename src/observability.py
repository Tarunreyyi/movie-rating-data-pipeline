"""Execution tracking, failure sanitization, and JSON execution reporting."""

from dataclasses import asdict, dataclass, field
import json
import logging
from pathlib import Path
import re
import sys
from typing import Any

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if __package__ in (None, "") and _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.config import DEFAULT_PIPELINE_CONFIG

logger = logging.getLogger(__name__)

_URI_CREDENTIAL_PATTERN = re.compile(r"(://[^:/\s]+:)([^@/\s]+)(@)")
_KV_SECRET_PATTERN = re.compile(
    r"((?:password|passwd|pwd|secret|token)\s*=\s*)(?:'[^']*'|\"[^\"]*\"|[^\s,;)]+)",
    re.IGNORECASE,
)


def sanitize_error_message(message: str, max_length: int = 500) -> str:
    """Redact potential credentials or DSN passwords from exception text."""
    sanitized = _URI_CREDENTIAL_PATTERN.sub(r"\1***\3", message)
    sanitized = _KV_SECRET_PATTERN.sub(r"\1***", sanitized)
    sanitized = " ".join(sanitized.split())
    if len(sanitized) > max_length:
        return f"{sanitized[: max_length - 3]}..."
    return sanitized


@dataclass(frozen=True)
class FailureDetails:
    """Structured metadata captured when a pipeline execution fails."""

    failed_step: str
    error_category: str
    error_message: str
    retry_attempts: int
    final_status: str = "FAILED"


@dataclass
class PipelineExecutionReport:
    """Complete execution report covering timings, counts, quality, and failures."""

    status: str
    started_at: str
    ended_at: str
    total_duration_seconds: float
    step_durations_seconds: dict[str, float] = field(default_factory=dict)
    record_counts: dict[str, dict[str, int]] = field(default_factory=dict)
    data_quality_status: str = "NOT_RUN"
    data_quality_warnings: int = 0
    load_attempts: int = 0
    retry_attempts: int = 0
    failure: FailureDetails | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize the execution report into a JSON-compatible dictionary."""
        return asdict(self)


def export_execution_report(
    report: PipelineExecutionReport,
    output_path: Path | None = None,
) -> Path:
    """Write the PipelineExecutionReport JSON file containing zero credentials."""
    target_path = output_path or DEFAULT_PIPELINE_CONFIG.execution_report_file
    target_path.parent.mkdir(parents=True, exist_ok=True)
    target_path.write_text(
        json.dumps(report.to_dict(), indent=2),
        encoding="utf-8",
    )
    logger.info("Pipeline execution report exported to %s", target_path)
    return target_path
