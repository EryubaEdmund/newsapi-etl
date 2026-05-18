-- =============================================================
-- NewsAPI ETL Pipeline — Database Schema
-- =============================================================
-- Run this script once before triggering the Airflow DAG.
--
--   psql -U <user> -d <database> -f sql/create_table.sql
-- =============================================================

CREATE TABLE IF NOT EXISTS news_articles (
    id           SERIAL PRIMARY KEY,
    source       TEXT,
    author       TEXT,
    title        TEXT,
    description  TEXT,
    url          TEXT,
    published_at TIMESTAMPTZ,
    ingested_at  TIMESTAMPTZ DEFAULT NOW()
);

-- Optional: index on published_at for time-range queries
CREATE INDEX IF NOT EXISTS idx_news_articles_published_at
    ON news_articles (published_at DESC);

-- Optional: index on source for source-based filtering
CREATE INDEX IF NOT EXISTS idx_news_articles_source
    ON news_articles (source);
