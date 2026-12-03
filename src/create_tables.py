"""Database schema initialization helper using sql/create_tables.sql."""

import logging
from pathlib import Path
import sys

from sqlalchemy.engine import Engine

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if __package__ in (None, "") and _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.config import DEFAULT_PIPELINE_CONFIG, setup_logging
from src.db_connection import get_engine

logger = logging.getLogger(__name__)


def create_tables(
    sql_file: Path | None = None,
    db_engine: Engine | None = None,
) -> None:
    """Execute DDL statements from SQL file inside a single transaction."""
    sql_path = sql_file or DEFAULT_PIPELINE_CONFIG.create_tables_sql_file
    if not sql_path.exists():
        raise FileNotFoundError(f"Table creation SQL file not found: {sql_path}")

    engine = db_engine or get_engine()

    try:
        sql_script = sql_path.read_text(encoding="utf-8")
        with engine.begin() as connection:
            connection.exec_driver_sql(sql_script)
        logger.info("Database tables verified/created successfully from %s.", sql_path)
    except Exception:
        logger.exception("Error creating database tables from %s.", sql_path)
        raise


if __name__ == "__main__":
    setup_logging()
    create_tables()
