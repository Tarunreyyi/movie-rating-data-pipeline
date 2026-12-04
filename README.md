# Movie Rating Data Pipeline

## Project Overview

This project is an end-to-end data engineering pipeline built using Python and PostgreSQL.

It processes the MovieLens dataset by extracting movie and rating information from CSV files, transforming and validating the data, and loading the cleaned data into a PostgreSQL database.

The project also includes SQL analytical queries to generate insights about movies and user ratings.

## Technologies Used

- Python 3
- Pandas
- PostgreSQL
- SQLAlchemy
- Psycopg2
- Python-dotenv
- Pytest
- Docker & Docker Compose
- Git

## Dataset

Source: [MovieLens Latest Small Dataset](https://grouplens.org/datasets/movielens/latest/)

| Dataset | Records |
|---|---:|
| Movies | 9,742 |
| Ratings | 100,836 |

## Project Structure

```text
movie-rating-data-pipeline/
│
├── data/
│   ├── movies.csv
│   └── ratings.csv
│
├── src/
│   ├── __init__.py
│   ├── config.py
│   ├── create_tables.py
│   ├── data_quality.py
│   ├── db_connection.py
│   ├── extract.py
│   ├── transform.py
│   ├── load.py
│   └── main.py
│
├── tests/
│   ├── conftest.py
│   ├── test_config.py
│   ├── test_data_quality.py
│   ├── test_docker_config.py
│   ├── test_extract.py
│   ├── test_load.py
│   ├── test_pipeline.py
│   └── test_transform.py
│
├── sql/
│   ├── create_tables.sql
│   └── analysis.sql
│
├── logs/
├── reports/
│
├── .dockerignore
├── .env
├── .env.example
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── pytest.ini
├── README.md
├── requirements.txt
└── requirements-dev.txt
```

## Pipeline Workflow

### 1. Extraction

- Reads movies and ratings CSV files using Pandas.
- Checks whether the source files exist.
- Logs extraction activity and record counts.

### 2. Transformation

- Handles missing values.
- Removes duplicate records.
- Validates movie IDs and user IDs.
- Validates ratings between 0.5 and 5.0.
- Removes ratings associated with nonexistent movies.
- Preserves rating timestamps.

### 3. Loading

- Connects to PostgreSQL using SQLAlchemy.
- Loads movies before ratings to maintain referential integrity.
- Uses temporary staging tables and batch inserts.
- Uses transactions for safer loading.
- Prevents duplicate records during sequential pipeline reruns.

### 4. SQL Analytics

The project includes six analytical queries:

1. Top 10 highest-rated movies with at least 50 ratings.
2. Top 10 most-rated movies.
3. Average rating by genre.
4. Total ratings submitted by each user.
5. Overall average movie rating.
6. Top 10 most active users.

## Database Details

Database name: `movie_rating_db`

Tables:

- `movies`
- `ratings`

Expected record counts after loading:

| Table | Records |
|---|---:|
| movies | 9,742 |
| ratings | 100,836 |

## Setup and Execution

### 1. Clone the repository

```bash
git clone <your-github-repository-url>
cd movie-rating-data-pipeline
```

### 2. Create a virtual environment

```bash
python -m venv venv
source venv/Scripts/activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure environment variables

Create a `.env` file in the project root:

```env
DB_USER=your_postgres_username
DB_PASSWORD=your_postgres_password
DB_HOST=localhost
DB_PORT=5432
DB_NAME=movie_rating_db
```

Never commit your `.env` file or share database credentials.

### 5. Run the pipeline

```bash
python src/main.py
# or as a module:
python -m src.main
```

## Docker Setup & Execution

Containerizing the pipeline lets you run both the Python ETL job and an isolated PostgreSQL 16 database with a single command.

### How Your Local Database Stays Untouched

- **Isolated Volume**: Docker stores its database files in a dedicated named volume (`movie_rating_postgres_data`), completely separate from your local Windows PostgreSQL data directory.
- **Separate Host Port**: The Docker PostgreSQL service maps host port `5433` (configurable via `DOCKER_DB_PORT`) to container port `5432`, so your local PostgreSQL instance on `localhost:5432` remains completely independent.
- **No Baked Secrets**: `.dockerignore` excludes `.env`. Credentials are injected only at container runtime via `env_file: .env`, while `DB_HOST` is overridden inside the container network to `postgres`.
- **Automatic Schema Initialization**: On first boot of the fresh Docker volume, `./sql/create_tables.sql` is mounted read-only into `/docker-entrypoint-initdb.d/01_create_tables.sql` to create `movies` and `ratings`.

### Prerequisites

1. Install [Docker Desktop](https://www.docker.com/products/docker-desktop/) (includes Docker Compose v2).
2. Ensure `.env` exists in the project root (copy `.env.example` if starting fresh).

### Build and Run

```bash
# Build the pipeline image and start PostgreSQL + ETL pipeline
docker compose up --build

# Or run detached in the background:
docker compose up -d --build
```

Docker waits until the `postgres` healthcheck (`pg_isready`) reports healthy before starting `pipeline`. Logs and the JSON data-quality report are written directly to `./logs/pipeline.log` and `./reports/data_quality_report.json`.

### Verify Rerun Idempotency & Data

```bash
# Check container health and the isolated Docker volume
docker compose ps -a
docker volume ls

# Re-run the pipeline container against the same Docker volume (inserts 0 duplicates)
docker compose run --rm pipeline

# Inspect row counts inside the Docker PostgreSQL container (replace user/db if customized in .env)
docker compose exec postgres psql -U postgres -d movie_rating_db -c "SELECT COUNT(*) AS movies FROM movies;"
docker compose exec postgres psql -U postgres -d movie_rating_db -c "SELECT COUNT(*) AS ratings FROM ratings;"
```

### Stop and Cleanup

- `docker compose down` stops and removes the containers while **preserving** the `movie_rating_postgres_data` named volume (your Docker database records stay intact for future runs).
- `docker compose down -v` stops the containers **and permanently deletes** the `movie_rating_postgres_data` named volume. Only use `-v` when you intentionally want a clean slate.

```bash
# Safe shutdown (preserves Docker PostgreSQL data volume)
docker compose down

# Destructive cleanup (deletes the isolated Docker PostgreSQL volume — use with caution)
# docker compose down -v
```

## Automated Testing

Run the isolated `pytest` suite (uses mocked database connections and never touches live PostgreSQL):

```bash
pip install -r requirements-dev.txt
pytest
```

## Logging

Pipeline execution details are recorded in:

```text
logs/pipeline.log
```

The logs include timestamps, execution steps, record counts, and errors.

## Testing and Validation

The following checks have been verified:

- **Automated Test Suite (`pytest`)**: 57 tests covering config/credential safety, CSV extraction, transformation rules, data quality validation, mocked database loading/idempotency, and Docker configuration.
- **Data Quality Validation**: Pre- and post-transformation checks pass on the MovieLens dataset (`9,742` movies, `100,836` ratings, `0` warnings, `0` errors) and export aggregate metrics to `reports/data_quality_report.json`.
- **Local PostgreSQL Pipeline**: Initial load and sequential rerun verified against local PostgreSQL (`9,742` movies, `100,836` ratings, `0` duplicates on rerun) and SQL analytical queries executed.
- **Dockerized Pipeline & Rerun**:
  - Initial `docker compose up --build` run extracted, validated (`PASS`), and loaded `9,742` movies and `100,836` ratings into the isolated `movie_rating_postgres` container (`movie_rating_postgres_data` volume).
  - Subsequent `docker compose run --rm pipeline` rerun reported `0` movies inserted, `0` ratings inserted, `9,742` total movies, `100,836` total ratings, `Data Quality: PASS`, `0` warnings, and `0` errors.

## Future Enhancements

- Automate pipeline execution and CI/CD with GitHub Actions.
- Implement Apache Airflow orchestration.
- Build a dashboard using Power BI.

## Author

Data Engineering Project – Movie Rating Data Pipeline