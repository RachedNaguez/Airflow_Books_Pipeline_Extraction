# dag - directed acyclic graph

# tasks : 1) fetch amazon data (extract) 2) clean data (transform) 3) create and store data in table on postgres (load)
# operators : Python Operator and PostgresOperator
# hooks - allows connection to postgres
# dependencies

from datetime import datetime, timedelta
from airflow import DAG
import requests
import pandas as pd
from bs4 import BeautifulSoup
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import time
import random

# 1) fetch amazon data (extract) 2) clean data (transform)

headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.5",
    "Accept-Encoding": "gzip, deflate, br",
    "Connection": "keep-alive",
    "Upgrade-Insecure-Requests": "1",
}


def get_amazon_data_books(num_books, ti):
    base_url = "https://www.amazon.com/s?k=data+engineering+books"

    books = []
    seen = set()

    page = 1
    max_pages = 5

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
        "Accept-Language": "en-US,en;q=0.9",
    }

    while len(books) < num_books and page <= max_pages:
        url = f"{base_url}&page={page}"
        response = requests.get(url, headers=headers, timeout=20)

        if response.status_code != 200:
            print(f"Blocked or error page {page}: {response.status_code}")
            break

        soup = BeautifulSoup(response.text, "html.parser")

        results = soup.select("div[data-component-type='s-search-result']")

        if not results:
            print("No results → likely CAPTCHA or HTML change")
            break

        for item in results:
            try:
                title_el = item.select_one("h2 span")

                if not title_el:
                    continue

                title = title_el.get_text(strip=True)

                if title in seen:
                    continue
                seen.add(title)

                # PRICE (safe parsing)
                whole = item.select_one("span.a-price-whole")
                frac = item.select_one("span.a-price-fraction")

                if whole and frac:
                    price = f"{whole.get_text(strip=True).replace('.', '')}.{frac.get_text(strip=True)}"
                else:
                    price = None

                # RATING
                rating_el = item.select_one("span.a-icon-alt")
                rating = rating_el.get_text(strip=True) if rating_el else None

                # AUTHOR (best-effort, often missing in search page)
                author_el = item.select_one(
                    ".a-color-secondary .a-size-base+ .a-size-base"
                )
                author = author_el.get_text(strip=True) if author_el else None

                books.append(
                    {
                        "Title": title,
                        "Author": author,
                        "Price": price,
                        "Rating": rating,
                    }
                )

                if len(books) >= num_books:
                    break

            except Exception as e:
                print("Parse error:", e)
                continue

        page += 1
        time.sleep(random.uniform(2, 4))

    df = pd.DataFrame(books[:num_books]).drop_duplicates(subset=["Title"])

    ti.xcom_push(key="book_data", value=df.to_dict("records"))


# 3) create and store data in table on postgres (load)


def insert_book_data_into_postgres(ti):
    book_data = ti.xcom_pull(key="book_data", task_ids="fetch_book_data")
    if not book_data:
        raise ValueError("No book data found")

    postgres_hook = PostgresHook(postgres_conn_id="books_connection")
    insert_query = """
    INSERT INTO books (title, authors, price, rating)
    VALUES (%s, %s, %s, %s)
    """
    for book in book_data:
        postgres_hook.run(
            insert_query,
            parameters=(book["Title"], book["Author"], book["Price"], book["Rating"]),
        )


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 6, 20),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    "fetch_and_store_amazon_books",
    default_args=default_args,
    description="A simple DAG to fetch book data from Amazon and store it in Postgres",
    schedule=timedelta(days=1),
)

# operators : Python Operator and PostgresOperator
# hooks - allows connection to postgres


fetch_book_data_task = PythonOperator(
    task_id="fetch_book_data",
    python_callable=get_amazon_data_books,
    op_args=[50],  # Number of books to fetch
    dag=dag,
)

create_table_task = SQLExecuteQueryOperator(
    task_id="create_table",
    conn_id="books_connection",
    sql="""
    CREATE TABLE IF NOT EXISTS books (
        id SERIAL PRIMARY KEY,
        title TEXT NOT NULL,
        authors TEXT,
        price TEXT,
        rating TEXT
    );
    """,
    dag=dag,
)

insert_book_data_task = PythonOperator(
    task_id="insert_book_data",
    python_callable=insert_book_data_into_postgres,
    dag=dag,
)

# dependencies

fetch_book_data_task >> create_table_task >> insert_book_data_task
