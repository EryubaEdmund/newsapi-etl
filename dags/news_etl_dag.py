from airflow.sdk import dag, task
from datetime import datetime, timedelta
from dotenv import load_dotenv
from sqlalchemy import create_engine
import requests
import pandas as pd
import os

# Load environment variables
load_dotenv()

# API Configuration
NEWS_API_KEY = os.getenv("NEWS_API_KEY")
NEWS_URL = "https://newsapi.org/v2/everything"

# PostgreSQL Configuration
NEWS_DB_USER = os.getenv("NEWS_DB_USER")
NEWS_DB_PASSWORD = os.getenv("NEWS_DB_PASSWORD")
NEWS_DB_HOST = os.getenv("NEWS_DB_HOST")
NEWS_DB_PORT = os.getenv("NEWS_DB_PORT")
NEWS_DB_NAME = os.getenv("NEWS_DB_NAME")

# Database connection
engine = create_engine(
    f"postgresql+psycopg2://{NEWS_DB_USER}:{NEWS_DB_PASSWORD}@{NEWS_DB_HOST}:{NEWS_DB_PORT}/{NEWS_DB_NAME}"
)


@dag(
    dag_id="decorated_news_api_etl_dag",
    start_date=datetime(2026, 1, 1),
    schedule=timedelta(hours=6),
    catchup=False,
    tags=["news", "etl", "postgres"],
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
)
def news_etl_pipeline():

    @task
    def extract_news():
        """
        Extract news articles from NewsAPI /v2/everything endpoint.
        Fetches the latest 20 English-language technology articles
        sorted by publication date.
        """
        params = {
            "q": "technology",
            "language": "en",
            "sortBy": "publishedAt",
            "pageSize": 20,
            "apiKey": NEWS_API_KEY,
        }

        response = requests.get(NEWS_URL, params=params)

        if response.status_code != 200:
            raise Exception(f"API Request Failed: {response.text}")

        data = response.json()
        articles = data.get("articles", [])

        print(f"Extracted {len(articles)} articles from NewsAPI.")
        return articles

    @task
    def transform_news(articles: list) -> list:
        """
        Transform and clean raw article data returned by NewsAPI.
        Flattens the nested source object and selects relevant fields.
        Returns a list of record dicts ready for database insertion.
        """
        if not articles:
            print("No articles to transform.")
            return []

        cleaned_data = []
        for article in articles:
            cleaned_data.append(
                {
                    "source": article.get("source", {}).get("name"),
                    "author": article.get("author"),
                    "title": article.get("title"),
                    "description": article.get("description"),
                    "url": article.get("url"),
                    "published_at": article.get("publishedAt"),
                }
            )

        df = pd.DataFrame(cleaned_data)

        # Drop rows where both title and description are null
        df.dropna(subset=["title", "description"], how="all", inplace=True)

        # Truncate overly long text fields to prevent DB errors
        df["title"] = df["title"].str[:500]
        df["description"] = df["description"].str[:1000]

        print(f"Transformed {len(df)} articles after cleaning.")
        return df.to_dict(orient="records")

    @task
    def load_news(cleaned_data: list) -> None:
        """
        Load transformed article records into the PostgreSQL news_articles table.
        Uses append mode — run sql/create_table.sql first to create the table.
        """
        if not cleaned_data:
            print("No data to load.")
            return

        df = pd.DataFrame(cleaned_data)

        df.to_sql(
            "news_articles",
            engine,
            if_exists="append",
            index=False,
        )

        print(f"{len(df)} articles loaded successfully into news_articles.")

    # ETL Workflow
    articles = extract_news()
    transformed_articles = transform_news(articles)
    load_news(transformed_articles)


news_etl_pipeline()
