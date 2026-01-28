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
   - **Airflow UI**: [http://localhost:8081](http://localhost:8081) (User/Pass: `admin`/`admin`)
   - **MinIO Console**: [http://localhost:9001](http://localhost:9001) (User/Pass: `minioadmin`/`minioadmin`)
   - **Spark Master**: [http://localhost:8080](http://localhost:8080)
   - **Jupyter Notebook**: [http://localhost:8888](http://localhost:8888) (Token: `admin`)
   - **PostgreSQL**: `localhost:5432` (User/Pass: `airflow`/`airflow`)

## Structure
- `dags/`: Airflow directed acyclic graphs.
- `scripts/`: Python scripts for crawling and Spark jobs.
- `data/`: Local mapping for MinIO and Postgres storage (Git ignored).
- `config/`: Configuration files.

## Development Workflow
1. Write crawler scripts in `scripts/crawler/`.
2. Write Spark jobs in `scripts/spark/`.
3. Create Airflow DAGs in `dags/` to orchestrate them.
