# Incremental Loading Strategy (Design Proposal)

> **Status:** Documentation only. No database schema changes have been implemented in Phase 5. Any schema or index changes below require explicit approval before execution.

---

## 1. Current Full-File Extraction & Loading Behavior

Today, the Movie Rating Data Pipeline runs a **full-snapshot batch ETL** on every execution:

1. **Extract ([`src/extract.py`](../src/extract.py))**: Reads the complete `data/movies.csv` (9,742 rows) and `data/ratings.csv` (100,836 rows) files into Pandas DataFrames.
2. **Validate & Transform ([`src/data_quality.py`](../src/data_quality.py), [`src/transform.py`](../src/transform.py))**: Validates all rows, strips whitespace, filters invalid records/orphans, and removes in-batch duplicates.
3. **Load ([`src/load.py`](../src/load.py))**: Inside a single PostgreSQL transaction:
   - Stages all transformed rows into `TEMP TABLE staging_movies` and `TEMP TABLE staging_ratings` (`ON COMMIT DROP`).
   - Inserts new movies with `INSERT INTO movies ... ON CONFLICT (movie_id) DO NOTHING`.
   - Inserts new ratings with `INSERT INTO ratings ... WHERE NOT EXISTS (...)` comparing `(user_id, movie_id, rating, rating_timestamp)`.

While this approach is **100% idempotent** and works well for ~100k rows, re-reading, re-staging, and comparing the entire historical dataset on every run does not scale efficiently to millions of ratings.

---

## 2. Recommended Incremental Loading Strategy

For larger or continuously arriving datasets, transition from full-snapshot loading to a **High-Watermark + Lookback Window** strategy (for `ratings`) paired with **Dimension Upsert** (for `movies`):

1. **Read Last Watermark**: Before extraction/filtering, fetch the last committed `max(rating_timestamp)` (high-watermark) for `ratings`.
2. **Filter Delta Records**: Extract or filter incoming rating records where:
   ```text
   timestamp > (last_watermark - lookback_window_seconds)
   ```
   *(If source data arrives as partitioned daily/hourly CSV drops rather than one growing CSV, track processed file names and SHA-256 checksums in a manifest so already-loaded files are skipped.)*
3. **Stage Only the Delta**: Load only the filtered candidate rows into `staging_movies` and `staging_ratings`.
4. **Idempotent Merge**: Deduplicate the small staging batch against permanent tables so any overlap from the lookback window is safely ignored.
5. **Advance Watermark Atomically**: Update the stored watermark inside the **same database transaction** as the `INSERT` so a failed or rolled-back run never advances the watermark past unloaded records.

---

## 3. Identifying New Movies and Ratings

- **Movies (`movies` table)**:
  - Natural primary key is `movie_id` (`INTEGER PRIMARY KEY`).
  - **New movies** are rows whose `movie_id` does not yet exist in `movies` (handled today by `ON CONFLICT (movie_id) DO NOTHING`).
  - **Updated movies** (e.g., corrected title or newly added genre tag) cannot be detected from `movies.csv` alone without comparing attributes against existing rows or tracking a source `updated_at` timestamp / row hash.
- **Ratings (`ratings` table)**:
  - Each rating event carries `rating_timestamp` (Unix epoch seconds).
  - **New ratings** typically have `rating_timestamp > last_watermark`.
  - Depending on business rules:
    - If users can submit multiple historical events, deduplicate on `(user_id, movie_id, rating, rating_timestamp)` or `(user_id, movie_id, rating_timestamp)`.
    - If a user's latest rating replaces an earlier rating for the same movie, `(user_id, movie_id)` acts as the natural key with an upsert comparing `rating_timestamp`.

---

## 4. Handling Late-Arriving Records

Real-world rating data can arrive out of order (for example, delayed upstream exports or offline mobile syncs). Relying strictly on `timestamp > last_watermark` would miss late-arriving records with older timestamps.

Recommended safeguards:
1. **Sliding Lookback Window**: Query `timestamp >= (last_watermark - lookback_window)` (for example, 24 hours or 7 days depending on upstream SLA). Combined with idempotent `ON CONFLICT` / `WHERE NOT EXISTS` deduplication, overlapping rows are skipped (`skipped` count) while late records inside the window are inserted.
2. **Movies Before Ratings (Referential Integrity)**: Always load new/updated `movies` before `ratings`. If a rating references a `movie_id` whose metadata has not arrived yet, quarantine those orphan rows to a dead-letter/retry file or log them as warnings rather than silently dropping them permanently.
3. **Periodic Full Reconciliation**: Schedule a periodic (e.g., weekly/monthly) full or wider-window backfill check to catch records that arrived beyond the lookback window.

---

## 5. Limitations of the Current Schema

Based on [`sql/create_tables.sql`](../sql/create_tables.sql):

```sql
CREATE TABLE IF NOT EXISTS movies (
    movie_id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    genres TEXT
);

CREATE TABLE IF NOT EXISTS ratings (
    user_id INTEGER NOT NULL,
    movie_id INTEGER NOT NULL,
    rating NUMERIC(2, 1) NOT NULL,
    rating_timestamp BIGINT NOT NULL,
    FOREIGN KEY (movie_id) REFERENCES movies(movie_id)
);
```

Key limitations for incremental loading:
1. **No `PRIMARY KEY` or `UNIQUE` Constraint on `ratings`**: PostgreSQL cannot use `ON CONFLICT (...) DO NOTHING` on `ratings`, forcing a `WHERE NOT EXISTS` lookup across four unindexed columns.
2. **No Indexes on `ratings`**: Neither `rating_timestamp`, `movie_id`, nor `(user_id, movie_id, rating_timestamp)` is indexed, which increases lookup cost as table size grows.
3. **No Watermark / Run Metadata Table**: There is currently no database table to store the last processed `rating_timestamp` transactionally alongside loaded data.
4. **No Audit Timestamps**: Neither table records `created_at` / `updated_at` in PostgreSQL, making downstream incremental extracts from PostgreSQL harder.
5. **Insert-Only Movie Loading**: `ON CONFLICT (movie_id) DO NOTHING` ignores title or genre updates for existing movies.

---

## 6. Future Schema Changes Requiring Explicit Approval

None of the following changes are implemented. They are proposed options for future phases if approved:

1. **Create a Watermark / Pipeline Audit Table (`etl_watermarks`)**:
   - Columns: `pipeline_name TEXT PRIMARY KEY`, `last_rating_timestamp BIGINT`, `last_run_status TEXT`, `updated_at TIMESTAMPTZ`.
   - Allows atomic watermark updates inside the same `engine.begin()` transaction as data loading.
2. **Add a Unique Constraint or Composite Key on `ratings`**:
   - First verify whether `(user_id, movie_id, rating_timestamp)` is unique in existing production data; if unique, adding a unique index enables faster `ON CONFLICT (user_id, movie_id, rating_timestamp) DO NOTHING`.
3. **Add Supporting Indexes**:
   - Index on `ratings(rating_timestamp)` for fast watermark queries and lookback-window scans.
   - Index on `ratings(movie_id)` to speed up foreign-key joins in `sql/analysis.sql`.
4. **Optional Audit Columns**:
   - `loaded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP` on `movies` and `ratings` for lineage and debugging.
