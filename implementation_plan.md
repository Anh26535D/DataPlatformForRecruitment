# Implementation Plan: End-to-End Modern Data Platform for IT Recruitment Market Intelligence

This document outlines the systematic implementation plan for the data platform project, based on the approved draft.

## 1. Project Overview
**Goal:** Build a Lambda/Kappa architecture data platform to crawl, process, store, and visualize IT recruitment data (ITViec, TopDev).
**Core Stack:** Python (Crawler), Kafka (Buffer), Spark (Processing), MinIO (Data Lake), PostgreSQL (Data Warehouse), Trino (Federated Query), Airflow (Orchestration), Superset (Visualization), Prometheus/Grafana (Monitoring).

---

## 2. Team Roles & Responsibilities

| Role | Member | Responsibilities | Key Technologies |
|------|--------|------------------|------------------|
| **A. Platform & DevOps** | Member A | Infrastructure (Docker), Orchestration (Airflow), Monitoring, Git Mgmt. | Docker, Airflow, Prometheus, Grafana |
| **B. Data Ingestion** | Member B | Crawling (Playwright), Kafka Producers, Streaming to Bronze Layer. | Python, Playwright, Kafka, Spark Streaming |
| **C. Data Warehouse** | Member C | Schema Design, Spark Batch Jobs (Cleaning, ETL), Data Quality. | PySpark, SQL, Postgres, Regex |
| **D. BI & Analytics** | Member D | Advanced Queries (Trino), Dashboards (Superset), Business Insights. | SQL, Trino, Superset |

---

## 3. Implementation Phases & Task Checklist

### Phase 1: Infrastructure Initialization (Priority 0)
**Objective:** Stable environment where all containers (MinIO, Postgres, Airflow, Spark) are running and connected.
**Owner:** Member A

- [ ] **Repository Setup**
    - [ ] Initialize Git repository.
    - [ ] Create project folder structure (`dags/`, `scripts/`, `config/`, `docker-compose.yml`).
- [ ] **Docker Environment**
    - [ ] Define `docker-compose.yml` with networks and volumes.
    - [ ] Service: MinIO (S3 compatible storage).
    - [ ] Service: PostgreSQL (Data Warehouse).
    - [ ] Service: Apache Airflow (Scheduler & Webserver).
    - [ ] Service: Spark (Master & Worker).
    - [ ] Service: Jupyter/Zeppelin (Optional, for easy prototyping).
- [ ] **Connectivity Testing**
    - [ ] Verify Airflow can connect to PostgreSQL.
    - [ ] Verify Spark can read/write to MinIO (configure S3a connector).

### Phase 2: Data Ingestion (Priority 1)
**Objective:** Acquire raw data and store it in the Data Lake (Bronze Layer).
**Owner:** Member B

- [ ] **Crawler Development**
    - [ ] Analyze HTML structure of target sites (ITViec, TopDev).
    - [ ] Develop Python script using Playwright to extract Job Title, Salary, Company, Skills.
    - [ ] Implement error handling and retry logic for crawler.
- [ ] **Data Pipeline Entry**
    - [ ] Setup Kafka (if using for real-time) or direct batch write.
    - [ ] Create Mock Data Generator (for testing pipeline volume without relying on live web).
- [ ] **Raw Storage (Bronze)**
    - [ ] Write script to save crawled data as JSON/Parquet to MinIO `raw` bucket.
    - [ ] Partition strategy: `/year/month/day/source/`.

### Phase 3: Data Processing & Modeling (Priority 2)
**Objective:** Clean, transform, and load data into the Data Warehouse (Silver/Gold Layer).
**Owner:** Member C (with support from D for Schema)

- [ ] **Schema Design** (Collaboration with Member D)
    - [ ] Define Star Schema: `Fact_Jobs`, `Dim_Skills`, `Dim_Company`, `Dim_Time`.
    - [ ] Create creation scripts (`init.sql`) for PostgreSQL.
- [ ] **ETL Jobs (Python)**
    - [ ] **Job 1 (Cleaning):** Normalize Salary (parse text to numbers), Standardize Locations.
    - [ ] **Job 2 (Extraction):** NLP/Regex to extract Skills from job descriptions.
    - [ ] **Job 3 (Load):** Write processed data to MinIO `silver` bucket (Parquet).
    - [ ] **Job 4 (Warehouse):** Load cleaned data into PostgreSQL tables.
- [ ] **Data Quality**
    - [ ] Implement checks (e.g., null checks, duplicate removal).

### Phase 4: Orchestration & Automation (Priority 3)
**Objective:** Automate the entire pipeline to run daily without manual intervention.
**Owner:** Member A

- [ ] **Airflow DAGs**
    - [ ] Create `recruitment_etl_daily` DAG.
    - [ ] Define task dependencies: Crawler -> Spark Cleaning -> DW Load.
    - [ ] Configure Sensors (wait for file presence) or trigger logic.
- [ ] **Error Handling**
    - [ ] Configure retries and alerts (email/Slack) on failure.

### Phase 5: Visualization & Analytics (Priority 4)
**Objective:** Derive insights and present them to end-users.
**Owner:** Member D

- [ ] **BI Setup**
    - [ ] Connect Apache Superset to PostgreSQL.
    - [ ] Connect Apache Superset to Trino (for Data Lake queries).
- [ ] **Dashboard Creation**
    - [ ] Design charts: Top Skills by Salary, Job Market Trends, Company remote work ratio.
    - [ ] Create interactive filters (City, Level, Skill).
- [ ] **Advanced Analytics (Hard Mode)**
    - [ ] Setup Trino (PrestoSQL) to query directly from MinIO Parquet files.
    - [ ] Perform federated queries (Join Postgres data with MinIO historical archives).

### Phase 6: Monitoring & Optimization (Priority 5)
**Objective:** Ensure system health and performance.
**Owner:** Member A & All

- [ ] **System Monitoring**
    - [ ] Configure Prometheus to scrape metrics from Airflow and Docker containers.
    - [ ] Build Grafana Dashboard (CPU/RAM usage, Task durations, Success rates).
- [ ] **Optimization**
    - [ ] Review Spark job performance (tuning executors/memory).
    - [ ] Refactor Crawler for speed/stealth.

---

## 4. Next Actions (Immediate)
1.  **Member A:** Create the `docker-compose.yml` file (Priority 0).
2.  **Member C & D:** Meeting to finalize Database Schema.
3.  **Member B:** Verify `playwright` installation and test simple crawl.
