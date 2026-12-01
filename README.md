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
│   ├── extract.py
│   ├── transform.py
│   ├── load.py
│   ├── db_connection.py
│   └── main.py
│
├── sql/
│   └── analysis.sql
│
├── logs/
│
├── .env
├── .gitignore
├── README.md
└── requirements.txt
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
```

## Logging

Pipeline execution details are recorded in:

```text
logs/pipeline.log
```

The logs include timestamps, execution steps, record counts, and errors.

## Testing and Validation

The following checks have been performed:

- CSV extraction successful.
- Data transformation successful.
- PostgreSQL connection successful.
- Initial data loading successful.
- Sequential rerun tested without inserting duplicate records.
- SQL analytical queries executed.
- Database record counts verified.

## Future Enhancements

- Automate pipeline execution.
- Implement Airflow orchestration.
- Add automated data quality tests.
- Build a dashboard using Power BI.
- Containerize the pipeline using Docker.

## Author

Data Engineering Project – Movie Rating Data Pipeline