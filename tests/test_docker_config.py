"""Tests verifying Docker packaging, secret exclusion, and container config safety."""

import pytest

from src.config import BASE_DIR, DatabaseConfig


def test_dockerignore_excludes_secrets_and_dev_artifacts() -> None:
    """Verify .dockerignore excludes .env, venv, caches, Git metadata, and outputs."""
    dockerignore_path = BASE_DIR / ".dockerignore"
    assert dockerignore_path.exists()
    content = dockerignore_path.read_text(encoding="utf-8")
    lines = {line.strip() for line in content.splitlines() if line.strip() and not line.startswith("#")}

    expected_exclusions = {
        ".env",
        ".env.*",
        "venv/",
        "__pycache__/",
        ".pytest_cache/",
        ".git/",
        "logs/",
        "reports/",
        "tests/",
    }
    assert expected_exclusions.issubset(lines)


def test_dockerfile_security_and_entrypoint() -> None:
    """Verify Dockerfile installs dependencies, avoids copying .env, and runs src.main."""
    dockerfile_path = BASE_DIR / "Dockerfile"
    assert dockerfile_path.exists()
    content = dockerfile_path.read_text(encoding="utf-8")

    assert "FROM python:" in content
    assert "COPY requirements.txt ." in content
    assert "COPY src/ ./src/" in content
    assert "COPY sql/ ./sql/" in content
    assert "COPY data/ ./data/" in content
    assert "USER appuser" in content
    assert 'CMD ["python", "-m", "src.main"]' in content
    assert ".env" not in content


def test_docker_compose_isolation_healthcheck_and_dependencies() -> None:
    """Verify docker-compose.yml isolates DB storage/ports and uses health checks."""
    compose_path = BASE_DIR / "docker-compose.yml"
    assert compose_path.exists()
    content = compose_path.read_text(encoding="utf-8")

    assert "movie_rating_postgres_data:" in content
    assert "movie_rating_postgres_data:/var/lib/postgresql/data" in content
    assert "${DOCKER_DB_PORT:-5433}:5432" in content
    assert "./sql/create_tables.sql:/docker-entrypoint-initdb.d/01_create_tables.sql:ro" in content
    assert "pg_isready" in content
    assert "condition: service_healthy" in content
    assert "DB_HOST: postgres" in content
    assert 'DB_PORT: "5432"' in content
    assert "./logs:/app/logs" in content
    assert "./reports:/app/reports" in content
    assert "./data:/app/data:ro" in content


def test_env_example_contains_placeholders_only() -> None:
    """Verify .env.example exists and lists required keys without real credentials."""
    env_example = BASE_DIR / ".env.example"
    assert env_example.exists()
    content = env_example.read_text(encoding="utf-8")

    for key in ("DB_USER=", "DB_PASSWORD=", "DB_HOST=", "DB_PORT=", "DB_NAME="):
        assert key in content
    assert "your_secure_password_here" in content


def test_database_config_supports_docker_container_env_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Container env overrides (DB_HOST=postgres, DB_PORT=5432) load cleanly."""
    monkeypatch.setenv("DB_USER", "postgres")
    monkeypatch.setenv("DB_PASSWORD", "container_test_pw")
    monkeypatch.setenv("DB_HOST", "postgres")
    monkeypatch.setenv("DB_PORT", "5432")
    monkeypatch.setenv("DB_NAME", "movie_rating_db")

    cfg = DatabaseConfig.from_env()
    assert cfg.host == "postgres"
    assert cfg.port == 5432
    assert cfg.database == "movie_rating_db"
    assert "container_test_pw" not in repr(cfg)
