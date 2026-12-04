# Movie Rating Data Pipeline

[![Movie Rating Data Pipeline CI](https://github.com/Tarunreyyi/movie-rating-data-pipeline/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/Tarunreyyi/movie-rating-data-pipeline/actions/workflows/ci.yml)

An end-to-end, containerized Data Engineering pipeline that extracts, validates, transforms, and idempotently loads the MovieLens dataset (`9,742` movies and `100,836` ratings) into PostgreSQL—complete with automated `pytest` testing, JSON data quality & execution reporting, transient database retries, Apache Airflow orchestration, and GitHub Actions CI/CD.

---

## Problem Statement

Raw CSV exports commonly contain missing values, whitespace inconsistencies, out-of-range ratings, invalid timestamps, duplicate rows, and orphan foreign-key references. Loading them directly into a relational database risks corrupting analytics or creating duplicate rows when jobs rerun.

This pipeline solves those challenges by:
- Enforcing pre- and post-transformation data quality gates before opening a database transaction.
- Loading data through temporary PostgreSQL staging tables inside a single atomic transaction with idempotent deduplication (`0` duplicates on sequential reruns).
- Recording step-level timings, skipped counts, and sanitized failure reports on every run.
- Isolating execution across Docker containers, Apache Airflow, and GitHub Actions without touching your local PostgreSQL database.

---

## Key Features

- **Modular Python ETL**: Clean separation of configuration, extraction, validation, transformation, loading, observability, and orchestration ([`src/`](src/)).
- **Idempotent PostgreSQL Loading**: Transactional `TEMP TABLE ... ON COMMIT DROP` staging with `ON CONFLICT (movie_id) DO NOTHING` and `WHERE NOT EXISTS (...)` deduplication.
- **Data Quality Gate & JSON Reporting**: Distinguishes blocking schema/empty errors from recoverable row-level warnings and exports [`reports/data_quality_report.json`](docs/architecture.md#5-retries-failure-handling--data-quality-rules).
- **Observability & Safe DB Retries**: Measures `time.perf_counter()` durations per stage, tracks `inserted` vs. `skipped` counts accurately, retries only genuine transient DB connectivity errors with exponential backoff, and exports `reports/pipeline_execution_report.json` on both success and failure.
- **Dockerized Isolation**: Runs an isolated PostgreSQL 16 service (`movie_rating_postgres_data` volume, host port `5433`) alongside the standalone Python `3.14` pipeline container.
- **Apache Airflow Orchestration**: Orchestrates the 5 pipeline stages (`extract >> pre_validate >> transform >> post_validate >> load`) via [`dags/movie_rating_pipeline_dag.py`](dags/movie_rating_pipeline_dag.py) on `apache/airflow:2.10.4-python3.12` using shared staging files and an isolated Airflow metadata database.
- **Automated Testing & CI/CD**: `77` isolated `pytest` tests (mocked DB connections; never touches live PostgreSQL) validated automatically on GitHub Actions (`push`/`pull_request` to `master`, plus manual `workflow_dispatch`).

---

## Architecture Overview

See [docs/architecture.md](docs/architecture.md) for detailed system, ETL flow, and Airflow task dependency diagrams.

```mermaid
flowchart LR
    CSV["MovieLens CSVs (movies + ratings)"] --> EXT["Extract"]
    EXT --> PRE["Pre-Validate (Data Quality)"]
    PRE --> TRN["Transform & Clean"]
    TRN --> POST["Post-Validate"]
    POST --> LOD["Transactional Load + Retries"]
    LOD --> PG[("PostgreSQL 16 (movies & ratings)")]
    LOD --> RPT["JSON Quality & Execution Reports"]
    AF["Apache Airflow 2.10.4 (5-Task DAG)"] -.->|"Orchestrates via src/pipeline_tasks.py"| EXT
    CI["GitHub Actions (pytest + Compose check)"] -.->|"Validates on push / PR"| EXT
```

---

## Technology Stack

| Technology | Purpose |
|---|---|
| **Python 3.14 / 3.12** | Core ETL language (`3.14` app & CI; `3.12` inside official Airflow container) |
| **Pandas** | CSV extraction, vectorized cleaning, deduplication, and validation |
| **PostgreSQL 16** | Relational storage with PK/FK constraints and analytical SQL queries |
| **SQLAlchemy & Psycopg2** | Connection factory, `engine.begin()` transactions, and batch staging |
| **python-dotenv** | Runtime environment variable loading without hardcoding credentials |
| **pytest** | Isolated unit and integration test suite (`77` tests) |
| **Docker & Docker Compose** | Reproducible containers, health checks, and isolated database volumes |
| **Apache Airflow 2.10.4** | Scheduled and manual DAG orchestration (`LocalExecutor`) |
| **GitHub Actions** | Automated syntax, `pytest`, and Docker Compose validation |

---

## Dataset

Source: [MovieLens Latest Small Dataset](https://grouplens.org/datasets/movielens/latest/)

| Dataset | Records | Columns |
|---|---:|---|
| [data/movies.csv](data/movies.csv) | 9,742 | `movieId`, `title`, `genres` |
| [data/ratings.csv](data/ratings.csv) | 100,836 | `userId`, `movieId`, `rating`, `timestamp` |

---

## Project Structure

```text
movie-rating-data-pipeline/
│
├── .github/workflows/ci.yml           # GitHub Actions CI workflow
├── dags/
│   └── movie_rating_pipeline_dag.py   # Airflow DAG orchestrating the 5 ETL stages
├── data/
│   ├── movies.csv                     # Source MovieLens movies dataset
│   └── ratings.csv                    # Source MovieLens ratings dataset
├── docs/
│   ├── architecture.md                # Mermaid diagrams & system design documentation
│   └── incremental_loading_strategy.md # Proposed future incremental loading design
├── logs/                              # Standalone pipeline logs (logs/*.log gitignored)
├── reports/                           # Generated JSON quality & execution reports (gitignored)
├── sql/
│   ├── create_tables.sql              # PostgreSQL DDL for movies and ratings
│   └── analysis.sql                   # Six analytical PostgreSQL queries
├── src/
│   ├── __init__.py                    # Package marker
│   ├── config.py                      # Config dataclasses, retry settings, and logging
│   ├── create_tables.py               # Standalone table initialization script
│   ├── data_quality.py                # Reusable validation checks and quality report
│   ├── db_connection.py               # Lazy SQLAlchemy engine factory & connectivity check
│   ├── extract.py                     # CSV extraction and empty/missing checks
│   ├── load.py                        # Staging-table transactional load & transient retries
│   ├── main.py                        # Standalone pipeline entrypoint & step timings
│   ├── observability.py               # Credential sanitization & execution report exporter
│   ├── pipeline_tasks.py              # Airflow task wrappers using shared staging files
│   └── transform.py                   # Cleaning, normalization, and orphan filtering
├── staging/                           # Shared per-run CSV staging for Airflow tasks (gitignored)
├── tests/                             # 77 isolated pytest tests
├── .dockerignore                      # Excludes .env, venv, caches, tests, and outputs
├── .env.example                       # Environment variable template (no real secrets)
├── .gitignore                         # Ignores .env, venv, logs, reports, staging, caches
├── Dockerfile                         # Python 3.14-slim image for standalone pipeline
├── docker-compose.yml                 # App Postgres, pipeline, Airflow Postgres, webserver, scheduler
├── pytest.ini                         # Pytest configuration
├── requirements.txt                   # Production dependencies
└── requirements-dev.txt               # Testing dependencies (-r requirements.txt + pytest)
```

---

## Prerequisites

- **Local execution**: Python `3.14+`, Git (Windows Git Bash recommended), and a local PostgreSQL instance (optional if using Docker).
- **Containerized / Airflow execution**: [Docker Desktop](https://www.docker.com/products/docker-desktop/) with Docker Compose v2.

---

## Installation & Environment Setup (Windows Git Bash)

```bash
# 1. Clone the repository
git clone https://github.com/Tarunreyyi/movie-rating-data-pipeline.git
cd movie-rating-data-pipeline

# 2. Create and activate a virtual environment
python -m venv venv
source venv/Scripts/activate

# 3. Install runtime dependencies (or requirements-dev.txt to include pytest)
pip install -r requirements.txt

# 4. Create your local .env from the template only if it does not already exist (never overwrite an existing .env)
[ -f .env ] || cp .env.example .env
```

Review [`.env.example`](.env.example) for required variables (`DB_USER`, `DB_PASSWORD`, `DB_HOST`, `DB_PORT`, `DB_NAME`) and optional Docker/Airflow overrides (`DOCKER_DB_PORT`, `AIRFLOW_DB_*`, `AIRFLOW_ADMIN_*`, `AIRFLOW_WEB_PORT`). Never commit `.env` or share credentials.

---

## Local Execution (Standalone Python)

When running locally against your local Windows PostgreSQL (`localhost:5432`):

```bash
# First-time only: create `movies` and `ratings` tables if they do not exist yet
python src/create_tables.py

# Run the full ETL pipeline (both entrypoints are supported)
python src/main.py
# or
python -m src.main
```

Logs are written to `logs/pipeline.log`, and JSON reports are exported to `reports/data_quality_report.json` and `reports/pipeline_execution_report.json`.

---

## Docker Execution (Isolated PostgreSQL)

### Local vs. Docker PostgreSQL Isolation

| Instance | Host Port | Volume / Storage | Notes |
|---|---|---|---|
| **Local Windows PostgreSQL** | `5432` | Local Windows PostgreSQL data dir | Completely untouched by Docker |
| **Docker App PostgreSQL (`postgres`)** | `5433` (`DOCKER_DB_PORT`) | `movie_rating_postgres_data` | Initialized from [`sql/create_tables.sql`](sql/create_tables.sql) on first boot |
| **Airflow Metadata DB (`airflow-postgres`)** | Internal only (`5432` inside Docker network) | `airflow_postgres_data` | Isolated from `movies` and `ratings` tables |

Inside Docker Compose, `.env` is excluded from the image build via [`.dockerignore`](.dockerignore) and injected at container runtime with `DB_HOST=postgres` and `DB_PORT=5432`, keeping your local `.env` (`DB_HOST=localhost`) unchanged.

### Build, Run, and Verify Idempotency

```bash
# Build the pipeline image and start isolated PostgreSQL + pipeline
docker compose up --build postgres pipeline

# Re-run the pipeline container against the same Docker volume (inserts 0 duplicates)
docker compose run --rm pipeline

# Verify row counts inside the Docker PostgreSQL container (adjust user/db if customized in .env)
docker compose exec postgres psql -U postgres -d movie_rating_db -c "SELECT COUNT(*) AS movies FROM movies;"
docker compose exec postgres psql -U postgres -d movie_rating_db -c "SELECT COUNT(*) AS ratings FROM ratings;"
```

### Safe Shutdown (Preserves Data Volumes)

```bash
# Stop containers while preserving movie_rating_postgres_data and airflow_postgres_data
docker compose down
```

---

## Apache Airflow Orchestration

Apache Airflow (`apache/airflow:2.10.4-python3.12` with `LocalExecutor`) schedules and monitors the five pipeline stages (`extract >> pre_validate >> transform >> post_validate >> load`) daily at `02:00 UTC` (`0 2 * * *`) with `catchup=False`, `max_active_runs=1`, and `retries=2` (exponential backoff).

```bash
# 1. Start PostgreSQL + Airflow webserver and scheduler
docker compose up -d postgres airflow-webserver airflow-scheduler

# 2. Check container health and webserver status
docker compose ps -a
curl -s http://localhost:8080/health

# 3. Verify DAG parsing (0 import errors)
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags list

# 4. Unpause and trigger a manual DAG run
docker compose exec airflow-scheduler airflow dags unpause movie_rating_pipeline
docker compose exec airflow-scheduler airflow dags trigger movie_rating_pipeline

# 5. Inspect run and task states
docker compose exec airflow-scheduler airflow dags list-runs -d movie_rating_pipeline

# 6. Stop containers safely while preserving all Docker volumes
docker compose down
```

- **Airflow Web UI**: Open **http://localhost:8080** (default local dev login: `airflow` / `airflow`, configurable via `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`).
- **Task Logs**: In the UI, open `movie_rating_pipeline` → **Grid** view → click a task → **Log**, or stream via `docker compose logs -f airflow-scheduler`.

---

## SQL Analytics

Six analytical queries are provided in [`sql/analysis.sql`](sql/analysis.sql):
1. Top 10 highest-rated movies (minimum 50 ratings)
2. Top 10 most-rated movies
3. Average rating by genre (`STRING_TO_ARRAY` + `UNNEST`)
4. Total ratings submitted per user
5. Overall average movie rating
6. Top 10 most active users

Run them against the Docker PostgreSQL container from Git Bash (replace `postgres` and `movie_rating_db` with your configured `DB_USER` and `DB_NAME` from `.env` if customized):

```bash
docker compose exec -T postgres psql -U postgres -d movie_rating_db < sql/analysis.sql
```

---

## Data Quality & Observability

- **Data Quality Report (`reports/data_quality_report.json`)**: Records rule-by-rule `PASS`/`WARN`/`FAIL` outcomes, missing counts, duplicate counts, and stage counts (`extracted`, `invalid`, `transformed`, `inserted`, `db_total`).
- **Execution Report (`reports/pipeline_execution_report.json`)**: Records run status (`SUCCESS`/`FAILED`), UTC start/end timestamps, `time.perf_counter()` step and total durations, `inserted` vs. `skipped` counts, retry attempts, and sanitized failure metadata (`failed_step`, `error_category`, `error_message`).
- **Transient DB Retries**: `src/load.py` retries only genuine transient database connectivity/pool errors (up to 3 attempts with exponential backoff), rolling back each failed transaction before retrying. Permanent SQL/integrity errors fail immediately.

---

## Incremental Loading Strategy

The current pipeline performs **full-file CSV extraction and transactional staging with idempotent deduplication**. Incremental loading is **not yet implemented** in code; a complete architectural design proposal (high-watermark tracking on `rating_timestamp`, sliding lookback windows for late-arriving records, current schema limitations, and future schema changes requiring approval) is documented in [docs/incremental_loading_strategy.md](docs/incremental_loading_strategy.md).

---

## Automated Testing

The `pytest` suite uses mocked SQLAlchemy connections and blocks live `psycopg2.connect` and `.env` loading via [`tests/conftest.py`](tests/conftest.py), so tests never touch your local PostgreSQL database.

```bash
pip install -r requirements-dev.txt
python -m pytest -v
```

Current test suite: **77 tests passing** across configuration/credential safety, extraction, transformation, data quality, loading/retries/idempotency, observability, Docker configuration, Airflow DAG orchestration, and GitHub Actions CI configuration.

---

## CI/CD with GitHub Actions

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on `push` to `master`, `pull_request` targeting `master`, and manual `workflow_dispatch`:
1. Sets up Python `3.14` on `ubuntu-latest` with `pip` caching.
2. Installs `requirements.txt` and `requirements-dev.txt`.
3. Runs `python -m compileall -q src dags tests` and `python -m pytest -v`.
4. Validates `docker-compose.yml` via `docker compose config --quiet` using a temporary copy of `.env.example` (cleaned up immediately via `trap`, with no containers started and no artifacts uploaded).

To inspect results on GitHub, open the repository's **Actions** tab → **Movie Rating Data Pipeline CI**.

---

## Troubleshooting

- **Local PostgreSQL port conflict (`5432`)**: Docker maps PostgreSQL to host port `5433` (`DOCKER_DB_PORT`) specifically so your local Windows PostgreSQL on `5432` can run at the same time without conflicts.
- **`DB_PASSWORD` / missing `.env` error in Docker Compose**: Ensure `.env` exists in the project root (`[ -f .env ] || cp .env.example .env`) and `DB_PASSWORD` is set.
- **Airflow DAG shows as paused in UI**: Unpause via the UI toggle or run `docker compose exec airflow-scheduler airflow dags unpause movie_rating_pipeline`.
- **Git Bash path issues when running `docker compose exec`**: Prefix commands with `MSYS_NO_PATHCONV=1` if Git Bash rewrites container paths (for example, `MSYS_NO_PATHCONV=1 docker compose exec ...`).

---

## Future Enhancements

- Implement high-watermark incremental loading with a dedicated `etl_watermarks` table and `ratings` indexes (subject to schema approval; see [docs/incremental_loading_strategy.md](docs/incremental_loading_strategy.md)).
- Build an analytics dashboard (e.g., Power BI or Metabase) connected to PostgreSQL.
- Add automated linting/formatting checks (`ruff`) to the CI workflow.

---

## Author

Tarun Reyyi — Data Engineering Project (`Movie Rating Data Pipeline`)
