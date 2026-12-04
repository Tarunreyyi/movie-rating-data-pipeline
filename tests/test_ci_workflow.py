"""Tests verifying GitHub Actions CI workflow configuration and secret hygiene."""

from src.config import BASE_DIR


def test_ci_workflow_exists_with_required_triggers_and_steps() -> None:
    """Verify .github/workflows/ci.yml defines expected triggers, Python 3.14, pytest, and Compose check."""
    workflow_path = BASE_DIR / ".github" / "workflows" / "ci.yml"
    assert workflow_path.exists()
    content = workflow_path.read_text(encoding="utf-8")

    assert "push:" in content
    assert "pull_request:" in content
    assert "- master" in content
    assert "workflow_dispatch:" in content
    assert "runs-on: ubuntu-latest" in content
    assert 'python-version: "3.14"' in content
    assert "cache: pip" in content
    assert "pip install -r requirements.txt" in content
    assert "pip install -r requirements-dev.txt" in content
    assert "python -m compileall -q src dags tests" in content
    assert "python -m pytest -v" in content
    assert "docker compose config --quiet" in content
    assert "cp .env.example .env" in content
    assert "trap 'rm -f .env' EXIT" in content


def test_ci_workflow_follows_security_rules() -> None:
    """Verify workflow uses minimal permissions and never uploads artifacts or prints secrets."""
    workflow_path = BASE_DIR / ".github" / "workflows" / "ci.yml"
    content = workflow_path.read_text(encoding="utf-8")

    assert "permissions:\n  contents: read" in content
    assert "upload-artifact" not in content
    assert "secrets." not in content
    assert "docker compose up" not in content
    assert "docker compose down -v" not in content
    assert "DB_PASSWORD" not in content
