# System Architecture & Technical Design

This document explains the architecture, data flow, container isolation, orchestration, data quality checks, observability, and CI/CD design of the **Movie Rating Data Pipeline**.

---

## 1. Overall System Architecture

The system supports two ways to execute the **same** core Python ETL modules (`src/`):
1. **Standalone Execution**: Run `python src/main.py` / `python -m src.main` locally or inside the `pipeline` Docker container (`python:3.14-slim`).
2. **Orchestrated Execution**: Run via **Apache Airflow** (`apache/airflow:2.10.4-python3.12`) where each stage is scheduled, retried, and monitored through the Airflow UI.

```mermaid
flowchart TB
    subgraph SRC["Source Datasets"]
        MCSV["data/movies.csv (9,742 rows)"]
        RCSV["data/ratings.csv (100,836 rows)"]
    end

    subgraph CORE["Shared Python ETL Core (src/)"]
        CFG["config.py + db_connection.py"]
        EXT["extract.py"]
        DQ["data_quality.py"]
        TRN["transform.py"]
        LOD["load.py (staging + transient retries)"]
        OBS["observability.py"]
        MAIN["main.py (standalone orchestrator)"]
        TASKS["pipeline_tasks.py (Airflow stage adapter)"]
    end

    subgraph AIRFLOW["Apache Airflow (Docker Compose)"]
        AFINIT["airflow-init (db migrate + admin user)"]
        AFWEB["airflow-webserver (localhost:8080)"]
        AFSCHED["airflow-scheduler (LocalExecutor)"]
        DAG["dags/movie_rating_pipeline_dag.py"]
        AFDB[("airflow-postgres (airflow_postgres_data)")]
        STG["staging/{run_id}/ (shared CSV staging)"]
    end

    subgraph STORAGE["Application Database & Outputs"]
        APPDB[("postgres (localhost:5433 -> 5432, movie_rating_postgres_data)")]
        LOCALDB[("Local Windows PostgreSQL (localhost:5432 - untouched by Docker)")]
        LOGS["logs/pipeline.log"]
        DQR["reports/data_quality_report.json"]
        EXR["reports/pipeline_execution_report.json"]
        SQLA["sql/analysis.sql"]
    end

    subgraph CI["GitHub Actions CI/CD (.github/workflows/ci.yml)"]
        GHA["ubuntu-latest + Python 3.14"]
        PTEST["python -m pytest -v (77 tests)"]
        DVAL["docker compose config --quiet"]
    end

    MCSV --> EXT
    RCSV --> EXT
    MAIN --> EXT
    MAIN --> DQ
    MAIN --> TRN
    MAIN --> LOD
    MAIN --> OBS
    CFG --> MAIN

    DAG --> TASKS
    TASKS --> EXT
    TASKS --> DQ
    TASKS --> TRN
    TASKS --> LOD
    TASKS --> OBS
    TASKS <--> STG

    AFSCHED --> DAG
    AFINIT --> AFDB
    AFWEB <--> AFDB
    AFSCHED <--> AFDB

    LOD -->|"DB_HOST=postgres (Docker)"| APPDB
    LOD -.->|"DB_HOST=localhost (local run)"| LOCALDB
    APPDB --> SQLA
    DQ --> DQR
    OBS --> EXR
    MAIN --> LOGS

    GHA --> PTEST
    GHA --> DVAL
```

---

## 2. ETL Data Flow

Every run follows a strict five-stage pipeline before writing final reports. Invalid schemas or empty datasets stop the pipeline **before** any database transaction opens, while recoverable row-level issues are flagged as warnings and cleaned deterministically.

```mermaid
flowchart LR
    A["1. Extract (extract.py)"] --> B["2. Pre-Transform Quality Checks (data_quality.py)"]
    B -->|"Missing columns or 0 rows"| FAIL["Raise DataQualityError -> FAILED Report -> Stop"]
    B -->|"PASS or PASS_WITH_WARNINGS"| C["3. Transform (transform.py)"]
    C --> D["4. Post-Transform Verification (data_quality.py)"]
    D -->|"0 valid rows remain"| FAIL
    D -->|"Zero invalid rows verified"| E["5. Transactional Load (load.py)"]
    E -->|"Transient DB error"| RETRY["Rollback -> Exponential Backoff (up to 3 attempts)"]
    RETRY --> E
    RETRY -->|"Retries exhausted or permanent SQL error"| FAIL
    E -->|"Commit succeeded"| F["6. Export Reports (data_quality_report.json + pipeline_execution_report.json)"]
```

### How Data Moves Through Each Stage

1. **Extract ([`src/extract.py`](../src/extract.py))**: Validates file existence and reads `data/movies.csv` and `data/ratings.csv` into Pandas DataFrames, raising clear errors on missing or 0-byte files.
2. **Pre-Transformation Validation ([`src/data_quality.py`](../src/data_quality.py))**: Inspects raw extracted DataFrames for required columns, empty datasets, nulls, duplicates, invalid IDs, blank titles, rating bounds (`0.5–5.0`), positive integer timestamps, referential integrity, and row-count thresholds.
3. **Transform ([`src/transform.py`](../src/transform.py))**: Works on DataFrame copies to trim whitespace, default missing genres to `"(no genres listed)"`, coerce numeric types safely, drop invalid/duplicate records, cast IDs and timestamps to `int64`, and drop orphan ratings whose `movieId` does not exist in cleaned movies.
4. **Post-Transformation Verification ([`src/data_quality.py`](../src/data_quality.py))**: Re-validates transformed DataFrames to guarantee zero invalid records and non-empty outputs before opening a database transaction.
5. **Load ([`src/load.py`](../src/load.py))**: Opens a single `engine.begin()` transaction, creates `TEMP TABLE staging_movies` and `TEMP TABLE staging_ratings` (`ON COMMIT DROP`), batch-inserts via `to_sql(..., method="multi", chunksize=1000)`, loads `movies` (`ON CONFLICT (movie_id) DO NOTHING`), loads `ratings` (`WHERE NOT EXISTS (...)`), and queries final database row counts.
6. **Observability & Reporting ([`src/observability.py`](../src/observability.py))**: Measures per-step and total duration with `time.perf_counter()`, computes accurate load-stage `skipped` counts (`len(staged) - inserted`), redacts any credentials in exception messages, and exports `reports/data_quality_report.json` and `reports/pipeline_execution_report.json`.

---

## 3. Apache Airflow Orchestration & Task Dependencies

Airflow orchestrates the pipeline without duplicating ETL logic via [`dags/movie_rating_pipeline_dag.py`](../dags/movie_rating_pipeline_dag.py) and [`src/pipeline_tasks.py`](../src/pipeline_tasks.py).

```mermaid
flowchart LR
    EXT["extract"] --> PRE["pre_validate"] --> TRN["transform"] --> POST["post_validate"] --> LOD["load"]
    EXT -.->|"on_failure_callback"| FAILCB["record_airflow_task_failure -> pipeline_execution_report.json"]
    PRE -.->|"on_failure_callback"| FAILCB
    TRN -.->|"on_failure_callback"| FAILCB
    POST -.->|"on_failure_callback"| FAILCB
    LOD -.->|"on_failure_callback"| FAILCB
```

- **Schedule**: `0 2 * * *` (daily at 02:00 UTC) with `catchup=False` and `max_active_runs=1` to prevent overlapping runs.
- **No Large XCom Payloads**: Each task reads/writes intermediate CSVs inside `./staging/{run_id}/` and passes only small metadata dictionaries and file paths through XCom.
- **Task-Level Retries**: Configured with `retries=2`, `retry_delay=1 minute`, exponential backoff (`max_retry_delay=5 minutes`), and `on_failure_callback` for failure reporting.
- **Logging**: Airflow captures task logs inside the `airflow_logs` Docker volume (viewable in the Airflow UI at `http://localhost:8080`), while standalone runs write to `logs/pipeline.log`.

---

## 4. Database Storage & Docker Isolation

### PostgreSQL Schema ([`sql/create_tables.sql`](../sql/create_tables.sql))

- **`movies`**: `movie_id INTEGER PRIMARY KEY`, `title TEXT NOT NULL`, `genres TEXT`
- **`ratings`**: `user_id INTEGER NOT NULL`, `movie_id INTEGER NOT NULL`, `rating NUMERIC(2, 1) NOT NULL`, `rating_timestamp BIGINT NOT NULL`, `FOREIGN KEY (movie_id) REFERENCES movies(movie_id)`

### Three Separate Database Environments

| Environment | Host / Port | Storage Location | Purpose |
|---|---|---|---|
| **Local Windows PostgreSQL** | `localhost:5432` | Local Windows PostgreSQL data directory | Existing user database for standalone local runs (`python src/main.py`) |
| **Docker Application PostgreSQL** (`postgres`) | `postgres:5432` (internal) / `localhost:5433` (host) | Named volume `movie_rating_postgres_data` | Isolated database for `pipeline` container and Airflow `load` task |
| **Docker Airflow Metadata DB** (`airflow-postgres`) | `airflow-postgres:5432` (internal only, no host port) | Named volume `airflow_postgres_data` | Stores Airflow DAG runs, task states, and XCom metadata |

- **Secret Hygiene**: `.dockerignore` prevents `.env` from being baked into the Docker image. Compose injects `.env` at runtime and overrides `DB_HOST=postgres` and `DB_PORT=5432` inside the Docker network so your local `.env` (`DB_HOST=localhost`) stays untouched.

---

## 5. Retries, Failure Handling & Data Quality Rules

### Two Layers of Retry Protection

1. **In-Task Transient DB Retries (`src/load.py`)**:
   - `is_transient_db_error()` retries **only** genuine transient database connectivity/pool errors (`sqlalchemy.exc.DisconnectionError`, `sqlalchemy.exc.TimeoutError`, and `OperationalError` excluding permanent auth/missing-DB errors).
   - Permanent SQL errors (`IntegrityError`, `ProgrammingError`, `DataError`), invalid arguments (`ValueError`), and unrelated Python `TimeoutError`/`ConnectionError` fail immediately without retrying.
   - Exiting `with engine.begin()` rolls back the failed transaction and drops `ON COMMIT DROP` staging tables before exponential backoff (`1s`, `2s`, capped at `8s`).
2. **Airflow Task Retries (`dags/movie_rating_pipeline_dag.py`)**:
   - Retries any failed Airflow task up to 2 times (`1m` base delay with exponential backoff) using the preserved intermediate files in `./staging/{run_id}/`.

### Data Quality Severity Model (`src/data_quality.py`)

- **Blocking Errors (`FAIL` → raises `DataQualityError`, stops before DB load)**: Missing required columns, 0-row extracted datasets, or 0 valid rows remaining after transformation.
- **Warnings (`WARN` → logged and reported as `PASS_WITH_WARNINGS`)**: Missing/null cell values, invalid IDs, blank titles, ratings outside `0.5–5.0`, non-positive/non-integer timestamps, duplicate rows, orphan `movieId`s, and valid row counts below configured thresholds.

---

## 6. CI/CD Validation (`GitHub Actions`)

[`.github/workflows/ci.yml`](../.github/workflows/ci.yml) runs on `push` to `master`, `pull_request` to `master`, and `workflow_dispatch`:
- Uses `ubuntu-latest`, Python `3.14`, `pip` caching, and read-only `permissions: contents: read`.
- Runs `python -m compileall -q src dags tests` and `python -m pytest -v` (with `tests/conftest.py` blocking `psycopg2.connect` and `load_dotenv`).
- Validates `docker compose config --quiet` using a temporary copy of `.env.example` cleaned up via `trap 'rm -f .env' EXIT`—never starting containers, touching volumes, or uploading artifacts.

---

## 7. Technology Stack

| Technology | Version / Spec | Role in Pipeline | Why Chosen |
|---|---|---|---|
| **Python** | `3.14` (app) / `3.12` (Airflow) | Core ETL language | Rich data ecosystem; Airflow container uses Python `3.12` for official compatibility |
| **Pandas** | `3.1.2` | CSV extraction & vectorized cleaning | Fast tabular validation, deduplication, and type coercion for 100k+ rows |
| **PostgreSQL** | `16` (Docker) | Relational warehouse storage | ACID transactions, foreign keys, `ON CONFLICT` upserts, and analytical SQL (`UNNEST`, `STRING_TO_ARRAY`) |
| **SQLAlchemy & Psycopg2** | `2.1.9` / `2.9.13` | DB connection pooling & transactions | Clean `engine.begin()` context-managed transactions and safe parameterized URLs |
| **Docker & Compose** | Compose v2 | Containerization & multi-service orchestration | Reproducible environment and strict isolation from local PostgreSQL |
| **Apache Airflow** | `2.10.4` (`LocalExecutor`) | DAG scheduling & task orchestration | Visual run history, task dependencies, retries, and centralized task logs |
| **pytest** | `9.2.0` | Automated testing | Fixture-driven isolated unit and integration tests without live DB access |
| **GitHub Actions** | `ubuntu-latest` | Continuous integration | Automated syntax, test, and Compose config checks on every push/PR |

---

## 8. Project Structure

```text
movie-rating-data-pipeline/
├── .github/workflows/ci.yml           # GitHub Actions CI workflow
├── dags/
│   └── movie_rating_pipeline_dag.py   # Airflow DAG (extract -> pre_validate -> transform -> post_validate -> load)
├── data/
│   ├── movies.csv                     # MovieLens movies dataset (9,742 rows)
│   └── ratings.csv                    # MovieLens ratings dataset (100,836 rows)
├── docs/
│   ├── architecture.md                # System diagrams and technical architecture guide
│   └── incremental_loading_strategy.md # Future high-watermark incremental load proposal (not yet implemented)
├── logs/                              # Local/standalone runtime logs (logs/*.log gitignored)
├── reports/                           # Generated JSON quality & execution reports (reports/*.json gitignored)
├── sql/
│   ├── create_tables.sql              # DDL for movies and ratings tables
│   └── analysis.sql                   # Six PostgreSQL analytical queries
├── src/
│   ├── __init__.py                    # Package marker
│   ├── config.py                      # Paths, retry defaults, thresholds, and lazy DatabaseConfig
│   ├── create_tables.py               # Standalone SQL DDL runner
│   ├── data_quality.py                # Reusable validation rules and JSON quality report
│   ├── db_connection.py               # Lazy SQLAlchemy engine factory and connectivity check
│   ├── extract.py                     # CSV extraction and file validation
│   ├── load.py                        # Staging-table transactional load, skipped counts, and DB retries
│   ├── main.py                        # Standalone pipeline orchestrator with step timings
│   ├── observability.py               # Sanitized failure details and execution report exporter
│   ├── pipeline_tasks.py              # Airflow task wrappers using shared staging storage
│   └── transform.py                   # Cleaning, normalization, and referential integrity filtering
├── staging/                           # Per-run intermediate CSVs for Airflow tasks (gitignored)
├── tests/                             # 77 isolated pytest tests (mocked DB connections)
├── .dockerignore                      # Excludes .env, venv, caches, tests, and outputs from Docker build
├── .env.example                       # Template of required/optional environment variables (no secrets)
├── .gitignore                         # Excludes .env, venv, logs, reports, staging, and caches
├── Dockerfile                         # Python 3.14-slim non-root image for standalone pipeline
├── docker-compose.yml                 # Isolated app Postgres, pipeline, Airflow Postgres, webserver, scheduler
├── pytest.ini                         # Pytest discovery and pythonpath settings
├── requirements.txt                   # Production runtime dependencies
└── requirements-dev.txt               # Development/testing dependencies (-r requirements.txt + pytest)
```
