# Football League Data Pipeline ⚽

An automated, containerized batch data ingestion pipeline built to process and warehouse daily football match events. 

This project demonstrates a robust data engineering workflow, featuring automated data extraction, schema validation, data cleaning via Pandas, and loading into a PostgreSQL data warehouse, all orchestrated by Apache Airflow.

##  Architecture & Tech Stack

* **Orchestration:** Apache Airflow
* **Containerization:** Docker & Docker Compose
* **Data Processing:** Python (Pandas)
* **Data Warehouse:** PostgreSQL
* **Message Broker/Cache:** Redis & Kafka (for Airflow Celery backend & stream processing)
* **Testing:** Pytest

### Pipeline Flow (DAG: `football_daily_batch_pipeline`)
1.  **Sensor (`check_source_file`):** Monitors the `data/raw/` directory for daily batch files (e.g., `match_events_YYYYMMDD.csv`).
2.  **Validation & Cleaning:** Python ingestion scripts validate the schema, handle null values, and ensure correct data typing.
3.  **Load:** Cleaned records are upserted into the PostgreSQL `football_db`.
4.  **Transformation:** Triggers downstream tasks like refreshing materialized views for league analytics.

## 📂 Project Structure

\`\`\`text
football_league/
│
├── dags/                   # Airflow DAGs and task definitions
│   └── data/raw/           # Landing zone for incoming CSV files
├── ingestion/              # Core Python ETL logic and data models
├── tests/                  # Pytest unit tests for ingestion logic
│
├── .env.example            # Template for environment variables
├── .gitignore              # Ignored files and directories
├── docker-compose.yaml     # Docker infrastructure configuration
├── requirements.txt        # Python dependencies
└── README.md               # Project documentation
\`\`\`

## 🚀 Getting Started

### Prerequisites
* [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running.
* Python 3.8+ installed locally (for running tests).

### Installation & Setup

1.  **Clone the repository:**
    ```bash
    git clone [https://github.com/mathsandcodes-hash/football_league.git](https://github.com/mathsandcodes-hash/football_league.git)
    cd football_league
    ```

2.  **Environment Variables:**
    Create a `.env` file in the root directory based on the provided template:
    ```bash
    cp .env.example .env
    ```
    *(Ensure you add the necessary database credentials inside `.env`)*

3.  **Start the Infrastructure:**
    Launch Airflow, PostgreSQL, Redis, and Kafka using Docker Compose:
    ```bash
    docker compose -f docker-compose.yaml up -d
    ```

4.  **Access Airflow:**
    * Navigate to `http://localhost:8081` in your browser.
    * Login credentials: `airflow` / `airflow`.

### Triggering the Pipeline

1.  Set up the PostgreSQL connection in Airflow (Admin -> Connections) using the `host.docker.internal` host configuration.
2.  Drop a valid data file named `match_events_YYYYMMDD.csv` (matching today's date) into the `dags/data/raw/` directory.
3.  Toggle the `football_daily_batch_pipeline` DAG to active and trigger it manually via the Airflow UI.

## 🧪 Testing

To run the unit tests for the data ingestion logic, ensure you have set up a local virtual environment and installed the requirements:

```bash
python -m pytest
