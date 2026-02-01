# End-to-End Modern Data Platform for IT Recruitment

## Overview
This project implements a Lambda/Kappa architecture to analyze IT recruitment market trends using data from ITViec and TopDev.

## Prerequisites
- Docker Desktop (Windows/Mac/Linux)
- Git

## Quick Start
1. **Initialize the Environment**:
   ```bash
   docker-compose up -d
   ```
2. **Access Services**:
   - **Airflow UI**: [http://localhost:8081](http://localhost:8081) (User/Pass: `airflow`/`airflow`)
   - **MinIO Console**: [http://localhost:9001](http://localhost:9001) (User/Pass: `minioadmin`/`minioadmin`)

## Verifying the Setup (End-to-End Test)
The pipeline is split into three DAGs to demonstrate Single Responsibility:
1.  **`producer_job`**: Generates mock data and pushes to Kafka (`recruitment_data` topic).
2.  **`ingestion_job`**: Consumes from Kafka and dumps to MinIO (`bronze-layer` bucket).
3.  **`etl_job`**: Loads the latest file from MinIO into PostgreSQL (`random_recruitment_data` table).

**To Run:**
1.  Enable and Trigger `producer_job`. Wait for success.
2.  Enable and Trigger `ingestion_job`. Wait for success.
3.  Enable and Trigger `etl_job`. Wait for success.

**Verify:**
```bash
# Check rows in Postgres
docker exec airflow-postgres psql -U airflow -d airflow -c "SELECT count(*) FROM random_recruitment_data"
```

## Structure
- `dags/`: Airflow DAGs (Workflow definitions).
- `scripts/`: Python scripts (Business logic, Crawlers).
  - `crawler/`: Playwright scripts for extracting data.
  - `processing/`: Data transformation logic.
- `data/`: Local storage mapping (Git ignored).
- `config/`: Configuration files.

## Development Workflow & Guidelines

### 1. General Contribution Flow
1.  **Pull Changes**: Always `git pull origin main` before starting.
2.  **Create Branch**: Use `feature/your-feature-name` or `fix/issue-name`.
3.  **Develop**: Write code in the appropriate directories (see below).
4.  **Test**: Verified your changes locally using the `docker-compose` environment.
5.  **Commit**: Use conventional commits (e.g., `feat: add itviec crawler`, `fix: kafka connection`).

### 2. Role-Based Instructions

#### 👨‍💻 Member B: Data Ingestion (Crawlers)
*   **Where to work:** `scripts/crawler/`
*   **Task**:
    1.  Create a Playwright script (e.g., `itviec_crawler.py`).
    2.  Ensure it outputs data (JSON/List) or pushes directly to Kafka.
    3.  **Do not** hardcode credentials. Use environment variables if needed.
    4.  *Testing*: Run `python scripts/crawler/your_script.py` inside the container or locally to verify output.

#### 👷 Member C: Data Warehouse & Processing
*   **Where to work:** `scripts/processing/` and `dags/`
*   **Task**:
    1.  Write transformation logic (cleaning, deduping) in `scripts/processing/`.
    2.  Create/Update DAGs in `dags/` to orchestrate `MinIO -> Spark/Pandas -> Postgres`.
    3.  Define table schemas in Postgres (can use `init_warehouse.sql` or SQLAlchemy models).

#### 🕵️ Member D: BI & Analytics
*   **Where to work:** `scripts/analytics/` (optional) and BI Tools
*   **Task**:
    1.  Connect Superset to the Postgres Data Warehouse.
    2.  Create Views/Materialized Views in Postgres for faster querying.
    3.  Define Dashboards in Superset.

#### 🔧 Member A: Platform & DevOps
*   **Where to work:** Root level files, `docker-compose.yml`, `config/`
*   **Task**:
    1.  Manage `docker-compose.yml` services.
    2.  Ensure Airflow, Kafka, and Database health.
    3.  Assist others with container issues.

### 3. Integration Checklist (How to connect your script)
After writing your script, you must integrate it into the pipeline to ensure it runs automatically.

#### 📦 A. Managing Dependencies
If your script requires new Python libraries (e.g., `beautifulsoup4`, `selenium`):
1.  Open `docker-compose.yml`.
2.  Find the `x-airflow-common` block.
3.  Add the library to `_PIP_ADDITIONAL_REQUIREMENTS`:
    ```yaml
    _PIP_ADDITIONAL_REQUIREMENTS: ${_PIP_ADDITIONAL_REQUIREMENTS:- pandas ... beautifulsoup4}
    ```
4.  Restart the containers: `docker-compose up -d --build`.

#### 🔗 B. Hooking into Airflow
Your script is just a file until Airflow knows about it.
1.  For **Crawlers**: Modify `dags/producer_job.py`.
    *   Import your function: `from scripts.crawler.itviec_crawler import main as run_crawler`
    *   Update the `PythonOperator` to call `run_crawler` instead of the mock generator.
2.  For **Processing**: Modify `dags/etl_job.py`.
    *   Import your function: `from scripts.processing.cleaning import clean_data`
    *   Update the task flow to use your cleaning logic before loading to Postgres.

#### 🛠 C. Testing Integration
1.  Wait for Airflow to refresh the DAGs (or restart scheduler: `docker restart airflow-scheduler`).
2.  Trigger the specific DAG manually in the UI.
3.  Check the logs in Airflow UI -> "Graph" -> Click Task -> "Logs".
