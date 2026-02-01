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
A built-in smoke test DAG `end_to_end_data_pipeline` is included to verify the full flow: **Producer (Mock) -> Kafka -> MinIO -> Postgres**.

1.  **Open Airflow UI**: [http://localhost:8081](http://localhost:8081)
2.  **Enable the DAG**: Toggle the switch for `end_to_end_data_pipeline` to **ON** (blue).
3.  **Trigger Run**: Click the "Play" button (Trigger DAG) on the right side.
4.  **Verify Results**:
    *   **Airflow**: All tasks (`generate_produce_data`, `consume_kafka_to_minio`, `load_minio_to_postgres`) should turn dark green (Success).
    *   **MinIO**: A new CSV file (e.g., `recruitment_data_...csv`) should appear in the `bronze-layer` bucket.
    *   **Postgres**: The table `random_recruitment_data` will be populated. You can verify by running:
        ```bash
        docker exec airflow-postgres psql -U airflow -d airflow -c "SELECT count(*) FROM random_recruitment_data"
        ```

## Structure
- `dags/`: Airflow directed acyclic graphs.
- `scripts/`: Python scripts for crawling and processing.
- `data/`: Local mapping for MinIO and Postgres storage (Git ignored).
- `config/`: Configuration files.

## Development Workflow
1. Write crawler scripts in `scripts/crawler/`.
2. Write processing scripts in `scripts/processing/` (or `spark/` if needed later).
3. Create Airflow DAGs in `dags/` to orchestrate them.
