# End-to-End Modern Data Platform for IT Recruitment

## Overview
This project implements a Lambda/Kappa architecture to analyze IT recruitment market trends using real-time data from [ITViec](https://itviec.com) and [TopCV](https://topcv.vn).

## Prerequisites
- Docker Desktop (Windows/Mac/Linux)
- Git

## Quick Start
1. **Configure Environment Variables**:
   Copy the template file to create your local environment configuration:
   ```bash
   cp .env.template .env
   ```
   (Optional) Open `.env` and update the credentials if you wish to change the defaults.

2. **Initialize the Environment**:
   ```bash
   docker-compose up -d
   ```

3. **Access Services**:
   - **Airflow UI**: [http://localhost:8081](http://localhost:8081) (User/Pass: `airflow_admin`/`airflow_admin`)
   - **MinIO Console**: [http://localhost:9001](http://localhost:9001) (User/Pass: `minio_admin`/`minio_admin`)

## Verifying the Setup (End-to-End Test)
The pipeline is orchestrated via Airflow DAGs:
1.  **`recruitment_crawler_pipeline`**: Crawls data from ITViec and TopCV and pushes to Kafka (`recruitment_data` topic).
2.  **`ingestion_job`**: Consumes from Kafka and dumps to MinIO (`bronze-layer` bucket).
3.  **`etl_job`**: Loads the latest file from MinIO into PostgreSQL (`job_postings` table).

**To Run:**
1.  Enable and Trigger `recruitment_crawler_pipeline`. Wait for success.
2.  Enable and Trigger `ingestion_job`. Wait for success.
3.  Enable and Trigger `etl_job`. Wait for success.

**Verify:**
```bash
# Check rows in Postgres
docker exec airflow-postgres psql -U postgres_admin -d recruitment_dw -c "SELECT count(*) FROM job_postings"
```

## Structure
- `dags/`: Airflow DAGs.
  - `crawler_pipeline.py`: Main entry point for crawling.
  - `ingestion_job.py`: Consumer/Ingestion logic.
  - `etl_job.py`: Loading logic.
- `scripts/`: Python scripts.
  - `crawler/`: Actual Playwright/Selenium scripts (`itviec_crawler.py`, `topcv_crawler.py`).
  - `processing/`: Data cleanup scripts.
- `data/`: Local storage mapping (Git ignored).
- `config/`: Configuration files.

## Development Workflow & Guidelines

### 1. General Contribution Flow
1.  **Pull Changes**: Always `git pull origin main` before starting.
2.  **Develop**: 
    - Crawlers go in `scripts/crawler/`.
    - Processing logic goes in `scripts/processing/`.
3.  **Test**: Verify changes locally using the `docker-compose` environment.

### 2. Integration Checklist (How to connect your script)
After writing your script, you must integrate it into the pipeline via Airflow.

#### 📦 A. Managing Dependencies
If your script requires new Python libraries:
1.  Open `docker-compose.yml`.
2.  Find `_PIP_ADDITIONAL_REQUIREMENTS`.
3.  Add the library and restart containers: `docker-compose up -d --build`.

#### 🔗 B. Hooking into Airflow
1.  For **Crawlers**: 
    - Modify `dags/crawler_pipeline.py`.
    - Add a new `BashOperator` calling your script.
2.  For **Processing**:
    - Modify `dags/etl_job.py` or create a new transformation DAG.

## 🕷️ Crawler & Data Pipeline Operation Guide

### 🚀 1. System Access Points

| Service | Function | URL / Access | Credentials |
| :--- | :--- | :--- | :--- |
| **Airflow** | Orchestrator | [http://localhost:8081](http://localhost:8081) | `airflow_admin` / `airflow_admin` |
| **Postgres** | Data Warehouse | `localhost:5432` | `postgres_admin` / `postgres_admin` |
| **Kafka UI** | Message Inspector | [http://localhost:8085](http://localhost:8085) | *(No Auth)* |
| **MinIO** | Data Lake | [http://localhost:9001](http://localhost:9001) | `minio_admin` / `minio_admin` |
| **Chrome VNC**| Visual Debugger | [http://localhost:7900](http://localhost:7900) | `secret` (if asked) |
| **Superset** | Visualization | [http://localhost:8088](http://localhost:8088) | `superset_admin` / `superset_admin` |

### 🛠️ 2. Debugging Guide

#### 📜 A. Viewing Logs (Primary)
**Method 1: Airflow UI (Preferred)**
1.  Go to **Grid View** or **Graph View** of your DAG.
2.  Click on the specific task box (e.g., `crawl_itviec`).
3.  Click the **Logs** tab in the top menu.
4.  **Tip**: Click **Refresh** to see logs in real-time while the task is running.

**Method 2: Docker Logs (If Airflow UI is unresponsive)**
```bash
# View logs of the scheduler (where tasks usually run)
docker logs -f airflow-scheduler

# View logs of the webserver
docker logs -f airflow-webserver
```

#### 🐞 B. Crawler fails with "Element not found" or hangs
**Solution: Visual Debugging via VNC**
1.  Open [http://localhost:7900](http://localhost:7900).
2.  Click **Connect**.
3.  You will see the Chrome browser window inside the Docker container.
4.  **Check for**: CAPTCHAs, layout changes, or page loading issues.

#### 🐞 C. Kafka Connection Error
*   **Check**:
    1.  Go to **Kafka UI**. Is the cluster status green?
    2.  If running from **Host** (locally), valid address is `localhost:29092`.
    3.  If running from **Docker** (Airflow), valid address is `kafka:9092`.

#### 🐘 D. Connecting to Database (Recommended)
Instead of using raw SQL CLI, we recommend using **DBeaver** for a better experience.

**Connection Settings:**
*   **Database Type**: PostgreSQL
*   **Host**: `localhost`
*   **Port**: `5432`
*   **Database**: `recruitment_dw`
*   **Username**: `postgres_admin`
*   **Password**: `postgres_admin`

**⚠️ Troubleshooting: "Invalid Value for Parameter TimeZone"**
If you encounter `FATAL: invalid value for parameter "TimeZone": "Asia/Saigon"`, this is a DBeaver client issue.

**Fix 1: Connection Settings (Recommended)**
1.  Right-click your connection -> **Edit Connection**.
2.  Go to **Connection settings** -> **General**.
3.  Set **Time zone** to `Asia/Ho_Chi_Minh` (or `UTC`). Do NOT leave it Default if your system is set to "Asia/Saigon".
4.  Reconnect.

**Fix 2: Global Config (dbeaver.ini)**
1.  Close DBeaver.
2.  Go to DBeaver installation folder (e.g., `C:\Program Files\DBeaver`).
3.  Open `dbeaver.ini`.
4.  Add this line at the bottom:
    ```ini
    -Duser.timezone=Asia/Ho_Chi_Minh
    ```
5.  Restart DBeaver.
    -Duser.timezone=Asia/Ho_Chi_Minh
    ```
5.  Restart DBeaver.

## 📊 3. Visualization Guide (Apache Superset)
Superset is used to visualize the recruitment data.

### A. Initial Setup (First Time Only)

#### 1. Generate a Secret Key (Security)
Superset requires a strong `SUPERSET_SECRET_KEY` for session management.
1.  Run the following command to generate a random key:
    ```bash
    openssl rand -base64 42
    ```
2.  Open `.env` and update `SUPERSET_SECRET_KEY` with the output.

#### 2. Database Initialization
This project provides two methods to initialize the Superset database:
1.  **Automatic Python Script**: The `superset-init` container runs `scripts/init_superset_db.py` on every startup, creating the database if it doesn't exist.
2.  **SQL Init Script (Optional)**: If you prefer initializing via Postgres directly or want to create a dedicated user, you can use `scripts/init_superset.sql`.
    *   Mount it in `docker-compose.yml` under `postgres` volumes:
        ```yaml
        - ./scripts/init_superset.sql:/docker-entrypoint-initdb.d/init_superset.sql
        ```
    *   *Note: This only runs if the Postgres volume is empty (new installation).*
    *   *Bonus*: This script now also pre-loads sample data from TopCV into `job_postings` table for immediate visualization testing.

#### 3. Admin Account
When you run `docker-compose up`, the `superset-init` container automatically creates an admin user:
*   **Username**: `superset_admin`
*   **Password**: `superset_admin` (or as configured in `.env`)



### B. Connecting to Recruitment Data
1.  Login to Superset at [http://localhost:8088](http://localhost:8088).
2.  Go to **Settings** (top right) -> **Database Connections**.
3.  Click **+ Database**.
4.  Select **PostgreSQL**.
5.  Enter the connection details:
    *   **Host**: `postgres`
    *   **Port**: `5432`
    *   **Database Name**: `recruitment_dw`
    *   **Username**: `postgres_admin`
    *   **Password**: `postgres_admin`
    *   **Display Name**: `Recruitment Data Warehouse`
6.  Click **Connect** -> **Finish**.

### C. Creating Charts
1.  Go to **Datasets** -> **+ Dataset**.
2.  Select `Recruitment Data Warehouse` -> Schema `public` -> Table `job_postings` (or your fact table).
3.  Click **Create Dataset and Create Chart**.
4.  Start visualizing!
