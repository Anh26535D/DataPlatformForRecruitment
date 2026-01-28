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

## Verifying the Setup (Smoke Test)
A built-in smoke test DAG `smoke_test_pipeline` is included to verify connections between Airflow, MinIO, and PostgreSQL.

1.  **Open Airflow UI**: [http://localhost:8081](http://localhost:8081)
2.  **Enable the DAG**: Toggle the switch for `smoke_test_pipeline` to **ON** (blue).
3.  **Trigger Run**: Click the "Play" button (Update/Trigger) on the right side.
4.  **Verify Results**:
    *   **Airflow**: Both tasks (`generate_data`, `load_to_postgres`) should turn dark green (Success).
    *   **MinIO**: proper bucket `bronze-layer` created containing a csv file.
    *   **Postgres**: A table `smoke_test_results` will be created with dummy data.

## Structure
- `dags/`: Airflow directed acyclic graphs.
- `scripts/`: Python scripts for crawling and processing.
- `data/`: Local mapping for MinIO and Postgres storage (Git ignored).
- `config/`: Configuration files.

## Development Workflow
1. Write crawler scripts in `scripts/crawler/`.
2. Write processing scripts in `scripts/processing/` (or `spark/` if needed later).
3. Create Airflow DAGs in `dags/` to orchestrate them.
