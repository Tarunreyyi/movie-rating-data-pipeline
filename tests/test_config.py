"""Tests for configuration, credential safety, lazy DB engine, and module imports."""

import importlib
import os
from unittest.mock import MagicMock, patch

import psycopg2
import pytest

from src.config import DatabaseConfig
from src.db_connection import (
    build_database_url,
    get_engine,
    test_connection as verify_db_connection,
)


def test_live_postgres_guard_blocks_direct_connect() -> None:
    """Verify the test safety guard blocks real psycopg2 connections."""
    with pytest.raises(RuntimeError, match="forbidden"):
        psycopg2.connect(dbname="movie_rating_db")


def test_database_config_from_env_success(monkeypatch: pytest.MonkeyPatch) -> None:
    """Valid environment variables populate DatabaseConfig accurately."""
    monkeypatch.setattr("src.config.load_dotenv", lambda *args, **kwargs: None)
    monkeypatch.setenv("DB_USER", "test_user")
    monkeypatch.setenv("DB_PASSWORD", "test_secret_pw")
    monkeypatch.setenv("DB_HOST", "db.local")
    monkeypatch.setenv("DB_PORT", "5432")
    monkeypatch.setenv("DB_NAME", "test_db")

    cfg = DatabaseConfig.from_env()
    assert cfg.user == "test_user"
    assert cfg.host == "db.local"
    assert cfg.port == 5432
    assert cfg.database == "test_db"


def test_database_credentials_never_exposed_in_repr_or_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Passwords must never appear in repr(), str(), or validation exceptions."""
    secret = "TopSecret#98765"
    cfg = DatabaseConfig(
        user="de_user",
        password=secret,
        host="localhost",
        port=5432,
        database="movie_rating_db",
    )
    assert secret not in repr(cfg)
    assert secret not in str(cfg)

    monkeypatch.setattr("src.config.load_dotenv", lambda *args, **kwargs: None)
    with patch.dict(
        os.environ,
        {
            "DB_USER": "de_user",
            "DB_PASSWORD": secret,
            "DB_HOST": "localhost",
            "DB_PORT": "5432",
        },
        clear=True,
    ):
        with pytest.raises(ValueError) as exc_info:
            DatabaseConfig.from_env()
        assert "DB_NAME" in str(exc_info.value)
        assert secret not in str(exc_info.value)

    with patch.dict(
        os.environ,
        {
            "DB_USER": "de_user",
            "DB_PASSWORD": secret,
            "DB_HOST": "localhost",
            "DB_PORT": "bad_port",
            "DB_NAME": "movie_rating_db",
        },
        clear=True,
    ):
        with pytest.raises(ValueError) as exc_info:
            DatabaseConfig.from_env()
        assert "DB_PORT" in str(exc_info.value)
        assert secret not in str(exc_info.value)


@pytest.mark.parametrize("bad_port", ["0", "-1", "65536", "abc"])
def test_database_config_invalid_port(
    monkeypatch: pytest.MonkeyPatch,
    bad_port: str,
) -> None:
    """Out-of-range or non-numeric ports raise ValueError."""
    monkeypatch.setattr("src.config.load_dotenv", lambda *args, **kwargs: None)
    with patch.dict(
        os.environ,
        {
            "DB_USER": "u",
            "DB_PASSWORD": "p",
            "DB_HOST": "localhost",
            "DB_PORT": bad_port,
            "DB_NAME": "db",
        },
        clear=True,
    ):
        with pytest.raises(ValueError, match="DB_PORT"):
            DatabaseConfig.from_env()


def test_build_url_and_get_engine_mocked(monkeypatch: pytest.MonkeyPatch) -> None:
    """build_database_url and get_engine construct expected SQLAlchemy parameters."""
    cfg = DatabaseConfig("u", "secret", "localhost", 5432, "movie_rating_db")
    url = build_database_url(cfg)
    assert url.drivername == "postgresql+psycopg2"
    assert url.username == "u"
    assert url.host == "localhost"
    assert url.port == 5432
    assert url.database == "movie_rating_db"

    fake_engine = MagicMock()
    mock_create_engine = MagicMock(return_value=fake_engine)
    monkeypatch.setattr("src.db_connection.create_engine", mock_create_engine)

    engine = get_engine(cfg)
    assert engine is fake_engine
    mock_create_engine.assert_called_once_with(url)


def test_connection_helper_with_mock_engine(
    mock_db_engine: tuple[MagicMock, MagicMock],
) -> None:
    """verify_db_connection returns the server version and propagates failures cleanly."""
    engine, conn = mock_db_engine
    conn.execute.return_value.scalar_one.return_value = "PostgreSQL 16.2"
    assert verify_db_connection(db_engine=engine) == "PostgreSQL 16.2"

    conn.execute.side_effect = RuntimeError("connection timeout")
    with pytest.raises(RuntimeError, match="connection timeout"):
        verify_db_connection(db_engine=engine)


def test_modules_import_cleanly_without_env_vars() -> None:
    """All src modules must import without DB environment variables configured."""
    module_names = [
        "src.config",
        "src.db_connection",
        "src.create_tables",
        "src.extract",
        "src.transform",
        "src.load",
        "src.main",
    ]
    with patch.dict(os.environ, {}, clear=True):
        for name in module_names:
            mod = importlib.import_module(name)
            assert mod is not None
