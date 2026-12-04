"""Centralized configuration and logging setup for the Movie Rating Data Pipeline."""

from dataclasses import dataclass, field
import logging
import os
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR: Path = Path(__file__).resolve().parent.parent

LOG_FORMAT = "%(asctime)s - %(levelname)s - %(message)s"


@dataclass(frozen=True)
class DatabaseConfig:
    """PostgreSQL connection settings loaded from environment variables."""

    user: str
    password: str = field(repr=False)
    host: str
    port: int
    database: str

    @classmethod
    def from_env(cls, env_file: Path | None = None) -> "DatabaseConfig":
        """Load and validate database credentials from environment variables."""
        if env_file is not None:
            load_dotenv(dotenv_path=env_file)
        else:
            load_dotenv()

        required_keys = ("DB_USER", "DB_PASSWORD", "DB_HOST", "DB_PORT", "DB_NAME")
        env_values = {key: os.getenv(key) for key in required_keys}
        missing = [key for key, value in env_values.items() if not value]
        if missing:
            raise ValueError(
                f"Missing required database environment variables: {', '.join(missing)}"
            )

        raw_port = env_values["DB_PORT"]
        assert raw_port is not None
        try:
            port = int(raw_port)
        except ValueError as exc:
            raise ValueError("DB_PORT must be a valid integer.") from exc

        if not (1 <= port <= 65535):
            raise ValueError("DB_PORT must be between 1 and 65535.")

        return cls(
            user=str(env_values["DB_USER"]),
            password=str(env_values["DB_PASSWORD"]),
            host=str(env_values["DB_HOST"]),
            port=port,
            database=str(env_values["DB_NAME"]),
        )


@dataclass(frozen=True)
class PipelineConfig:
    """File paths and ETL processing parameters."""

    base_dir: Path = BASE_DIR
    data_dir: Path = BASE_DIR / "data"
    movies_file: Path = BASE_DIR / "data" / "movies.csv"
    ratings_file: Path = BASE_DIR / "data" / "ratings.csv"
    sql_dir: Path = BASE_DIR / "sql"
    create_tables_sql_file: Path = BASE_DIR / "sql" / "create_tables.sql"
    log_dir: Path = BASE_DIR / "logs"
    log_file: Path = BASE_DIR / "logs" / "pipeline.log"
    reports_dir: Path = BASE_DIR / "reports"
    quality_report_file: Path = BASE_DIR / "reports" / "data_quality_report.json"
    execution_report_file: Path = BASE_DIR / "reports" / "pipeline_execution_report.json"
    min_rating: float = 0.5
    max_rating: float = 5.0
    default_genres: str = "(no genres listed)"
    load_chunk_size: int = 1000
    min_movies_count: int = 1
    min_ratings_count: int = 1
    db_retry_max_attempts: int = 3
    db_retry_base_delay_seconds: float = 1.0
    db_retry_max_delay_seconds: float = 8.0


DEFAULT_PIPELINE_CONFIG = PipelineConfig()


def setup_logging(log_file: Path | None = None, level: int = logging.INFO) -> None:
    """Configure console and optional file logging for pipeline execution."""
    handlers: list[logging.Handler] = [logging.StreamHandler()]

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        handlers.insert(0, logging.FileHandler(log_file, encoding="utf-8"))

    logging.basicConfig(
        level=level,
        format=LOG_FORMAT,
        handlers=handlers,
        force=True,
    )
