"""PostgreSQL database engine factory and connection verification."""

import logging
from pathlib import Path
import sys

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine, URL

_PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if __package__ in (None, "") and _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.config import DatabaseConfig, setup_logging

logger = logging.getLogger(__name__)


def build_database_url(db_config: DatabaseConfig | None = None) -> URL:
    """Construct a SQLAlchemy PostgreSQL connection URL from config."""
    config = db_config or DatabaseConfig.from_env()
    return URL.create(
        drivername="postgresql+psycopg2",
        username=config.user,
        password=config.password,
        host=config.host,
        port=config.port,
        database=config.database,
    )


def get_engine(db_config: DatabaseConfig | None = None) -> Engine:
    """Create and return a SQLAlchemy Engine for PostgreSQL."""
    database_url = build_database_url(db_config)
    return create_engine(database_url)


def test_connection(db_engine: Engine | None = None) -> str:
    """Verify database connectivity and return the PostgreSQL server version."""
    engine = db_engine or get_engine()
    try:
        with engine.connect() as connection:
            version = str(connection.execute(text("SELECT version();")).scalar_one())
        logger.info("PostgreSQL connection successful: %s", version)
        return version
    except Exception:
        logger.exception("Database connection failed.")
        raise


if __name__ == "__main__":
    setup_logging()
    test_connection()