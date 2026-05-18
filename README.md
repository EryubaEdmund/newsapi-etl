# 📰 NewsAPI ETL Pipeline

An Apache Airflow-based ETL pipeline that extracts news articles from [NewsAPI](https://newsapi.org), transforms them into a clean structured format, and loads them into a PostgreSQL database — enabling trend analysis, sentiment tracking, and topic discovery over time.

> **Scheduled:** Runs every 6 hours · Fetches up to 20 English-language articles per run · Default query: `technology`

---

## Pipeline Architecture

```
NewsAPI /v2/everything
        │
        ▼
  [ extract_news ]       — GET request with query params
        │
        ▼
 [ transform_news ]      — Flatten, clean, and validate fields
        │
        ▼
   [ load_news ]         — Append to PostgreSQL news_articles table
```

---

## Features

- Runs every 6 hours via Airflow scheduler (`timedelta(hours=6)`)
- Fetches the latest English-language technology news from **NewsAPI `/v2/everything`**
- Cleans and normalises article fields (source, author, title, description, URL, publish time)
- Drops articles where both title and description are null
- Truncates overly long fields before insertion to prevent database errors
- Appends results to a `news_articles` table in PostgreSQL
- Built with the modern Airflow TaskFlow API (`@dag` and `@task` decorators)
- Auto-retries once on failure with a 2-minute delay

---

## Project Structure

```
newsapi-etl/
├── dags/
│   └── news_etl_dag.py      # Airflow DAG definition
├── sql/
│   └── create_table.sql     # PostgreSQL schema + indexes
├── .env.example             # Environment variable template
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Getting Started

### Prerequisites

- Python 3.8+
- Apache Airflow 2.9+
- PostgreSQL
- A NewsAPI key — [register here](https://newsapi.org/register) (free tier available)

### 1. Clone the repository

```bash
git clone https://github.com/yourname/newsapi-etl.git
cd newsapi-etl
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

### 3. Configure environment variables

```bash
cp .env.example .env
```

Open `.env` and fill in your values:

| Variable | Description |
|---|---|
| `NEWS_API_KEY` | Your NewsAPI key |
| `NEWS_DB_USER` | PostgreSQL username |
| `NEWS_DB_PASSWORD` | PostgreSQL password |
| `NEWS_DB_HOST` | Database host (e.g. `localhost`) |
| `NEWS_DB_PORT` | Database port (default: `5432`) |
| `NEWS_DB_NAME` | Target database name |

### 4. Set up the database

```bash
psql -U your_user -d your_db -f sql/create_table.sql
```

This creates the `news_articles` table and adds indexes on `published_at` and `source`.

### 5. Deploy the DAG

Copy the DAG file into your Airflow DAGs folder:

```bash
cp dags/news_etl_dag.py $AIRFLOW_HOME/dags/
```

Then trigger it manually from the Airflow UI, or wait for the scheduler to pick it up.

---

## DAG Overview

**DAG ID:** `decorated_news_api_etl_dag`

| Task | Description |
|---|---|
| `extract_news` | Sends a GET request to `NewsAPI /v2/everything` with query `technology`, sorted by `publishedAt`, fetching 20 articles per run |
| `transform_news` | Flattens the nested source object, selects fields, drops null rows, and truncates long strings |
| `load_news` | Converts cleaned records to a DataFrame and appends them to `news_articles` in PostgreSQL |

---

## Database Schema

```sql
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
```

The `ingested_at` column is set automatically at insert time, making it easy to track when each batch was loaded.

---

## About NewsAPI

[NewsAPI](https://newsapi.org) is a simple HTTP REST API for searching and retrieving live articles from over 150,000 sources worldwide. It exposes two primary endpoints:

- **`/v2/everything`** — searches all articles published in the last 5 years. This pipeline uses this endpoint for broad topic tracking and article discovery.
- **`/v2/top-headlines`** — returns breaking headlines by country, category, or publisher. Ideal for news tickers and live dashboards.

Results can be filtered by keyword, date range, source domain, and language, and sorted by publish date, relevance, or source popularity. An API key is required for all requests.

---

## Extending the Pipeline

- **Change the topic** — edit the `q` param in `extract_news()` to track any keyword or phrase
- **Multi-topic support** — run multiple extract tasks in parallel for different queries and load into separate tables
- **Sentiment analysis** — add a task between transform and load using `TextBlob` or HuggingFace `transformers`
- **Deduplication** — switch `if_exists="append"` to an upsert on `url` to avoid storing duplicate articles
- **Top headlines** — add a second DAG targeting `NewsAPI /v2/top-headlines` for breaking news tracking
- **Source filtering** — use the `sources` param to restrict extraction to specific publishers

---

## License

MIT
