# Amazon Books Data Engineering Pipeline

This project is a complete data engineering pipeline orchestrated by **Apache Airflow**. It extracts book data directly from Amazon search results, cleans and transforms the data using Pandas, and loads it into a PostgreSQL database.

## Architecture & Tools
*   **Orchestration**: Apache Airflow
*   **Database**: PostgreSQL (with PgAdmin for UI management)
*   **Extraction & Transformation**: Python, `requests`, `BeautifulSoup4`, `pandas`
*   **Package Management**: `uv`
*   **Containerization**: Docker Compose (Airflow + Postgres + PgAdmin)

## Detailed Scripts Description

### `dags/dag.py`
This is the core Airflow DAG file containing the entire pipeline logic. The DAG is named `fetch_and_store_amazon_books` and runs on a daily schedule. It contains three main tasks:

1.  **`fetch_book_data` (PythonOperator)**: 
    *   **Extraction**: Scrapes the Amazon search page for "Data Engineering" books using `requests` and `BeautifulSoup4`. It incorporates rate-limiting (using `time.sleep` and `random`) and custom HTTP headers to simulate a real browser and avoid CAPTCHAs.
    *   **Transformation**: Extracts the Title, Author, Price, and Rating from the HTML structure. Converts the raw data into a Pandas DataFrame to remove duplicates.
    *   **Load to XCom**: Pushes the cleaned data dictionary to Airflow's XCom so the downstream tasks can access it.

2.  **`create_table` (SQLExecuteQueryOperator)**: 
    *   Connects to the PostgreSQL database via Airflow Hooks (`books_connection`).
    *   Executes a `CREATE TABLE IF NOT EXISTS books` SQL query to ensure the target schema (id, title, authors, price, rating) is ready.

3.  **`insert_book_data` (PythonOperator)**: 
    *   Pulls the transformed book data from XCom.
    *   Iterates through the records and uses a `PostgresHook` to safely execute `INSERT INTO` SQL statements, loading the final data into the Postgres database.

---

## Setup & Execution Guide

### 1. Requirements & Setup
Ensure you have Docker and Docker Compose installed. 
First, download the Airflow docker-compose file and initialize the required directories and environment variables:
```bash
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/3.2.2/docker-compose.yaml'
mkdir -p ./dags ./logs ./plugins ./config
echo -e "AIRFLOW_UID=$(id -u)" > .env
```
> **Note:** For other operating systems, you may get a warning that `AIRFLOW_UID` is not set, but you can safely ignore it. You can also manually create an `.env` file in the same folder as `docker-compose.yaml` with the content `AIRFLOW_UID=50000` to get rid of the warning.

Install local Python dependencies using `uv`:
```bash
uv sync
```

### 2. Start the Docker Environment
Bring up Airflow, PostgreSQL, and PgAdmin:
```bash
docker-compose up -d
```
*   **Airflow UI**: `http://localhost:8080`
*   **PgAdmin UI**: Typically `http://localhost:5050` (check your docker-compose.yaml for the exact port)

### 3. Retrieve PostgreSQL IP Address
To connect Airflow and PgAdmin to your PostgreSQL database, you need to find the internal IP address of the Postgres container.

1.  List your running containers to find the Postgres container name:
    ```bash
    docker container ls
    ```
    *Look for the container running postgres (e.g., `amazon_books-postgres-1`).*

2.  Inspect the container to get its IP Address:
    ```bash
    docker inspect <container_name>
    ```
    *(Scroll through the JSON output to `NetworkSettings -> Networks -> IPAddress`, or run `docker inspect -f '{{range.NetworkSettings.Networks}}{{.IPAddress}}{{end}}' <container_name>`)*

### 4. Configure PgAdmin
1.  Open PgAdmin in your browser.
2.  Right-click **Servers** > **Register** > **Server**.
3.  **General Tab**: Give it a name (e.g., "Amazon Books DB").
4.  **Connection Tab**:
    *   **Host name/address**: Paste the **PostgreSQL IP Address** you retrieved from `docker inspect`.
    *   **Port**: `5432`
    *   **Username**: Your Postgres username (e.g., `airflow`)
    *   **Password**: Your Postgres password (e.g., `airflow`)
5.  Click **Save**. You can now view your database tables!

### 5. Configure Airflow Connection
1.  Open the Airflow UI (`http://localhost:8080`).
2.  Go to **Admin** > **Connections** and click the **+** (Add) button.
3.  Configure the connection:
    *   **Connection Id**: `books_connection`
    *   **Connection Type**: Postgres
    *   **Host**: Paste the **PostgreSQL IP Address** you retrieved from `docker inspect`.
    *   **Schema**: Your database name
    *   **Login**: Your Postgres username
    *   **Password**: Your Postgres password
4.  Click **Save**.

### 6. Trigger the DAG
Go back to the Airflow **DAGs** page. Unpause (enable) the `fetch_and_store_amazon_books` DAG and trigger it manually to watch your pipeline extract data from Amazon and load it into your newly connected Postgres database!
