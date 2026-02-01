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

## 3. Implementation Roadmap (Daily Breakdown)

This schedule assumes a 4-week sprint (20 working days).

### Week 1: Infrastructure & Foundation (Days 1-5)
**Goal:** Establish a stable environment and define data structures.

- **Day 1: Project Initialization** (Owner: A)
    - [x] Initialize Git repository & branch strategy.
    - [x] Create folder structure: `dags/`, `scripts/`, `config/`, `docker/`.
    - [x] Define `docker-compose.yml` base (Network, Volumes).

- **Day 2: Core Infrastructure Setup** (Owner: A)
    - [x] Service: MinIO (S3 Storage) - Configure buckets `raw`, `silver`.
    - [x] Service: PostgreSQL (Data Warehouse) - Init user/pass.
    - [ ] Service: Jupyter/Zeppelin (for prototyping).

- **Day 3: Processing & Orchestration Infrastructure** (Owner: A)
    - [x] Service: Apache Airflow (Webserver, Scheduler, Worker).
    - [ ] Service: Spark (Master, Worker) - Verify Scala/Python versions.
    - [x] Service: Kafka & Zookeeper (if using streaming).

- **Day 4: Connectivity & Configuration** (Owner: A)
    - [ ] Configure `fs.s3a` implementations for Spark -> MinIO.
    - [x] Verify Airflow connection to PostgreSQL.
    - [x] Verify Spark connection to MinIO.

- **Day 5: Schema Design** (Owner: C & D)
    - [ ] Finalize Star Schema: `Fact_Jobs`, `Dim_Skills`, `Dim_Company`, `Dim_Time`, `Dim_Location`.
    - [ ] Write and commit `init_warehouse.sql`.
    - [ ] Create corresponding table definitions in PostgreSQL.

---

### Week 2: Data Ingestion "Bronze Layer" (Days 6-10)
**Goal:** Automate data acquisition and raw storage.

- **Day 6: Crawler Prototyping** (Owner: B)
    - [ ] Analyze DOM structure of ITViec and TopDev.
    - [ ] Write experimental Playwright script to fetch HTML content.

- **Day 7: Crawler Development** (Owner: B)
    - [ ] Implement robust extraction: Job Title, Salary, Company, Skills, Date.
    - [ ] Handle pagination and dynamic content loading.
    - [ ] Implement "Stealth" mode (User-Agents, Sleep intervals).

- **Day 8: Bronze Layer Pipeline** (Owner: B)
    - [ ] Develop Producer script (Push crawled data to Kafka/Buffer).
    - [ ] Develop Consumer/Writer script (Write JSON/Parquet to MinIO `raw` bucket).
    - [ ] Partitioning logic: `s3://raw/source=itviec/year=2024/month=...`.

- **Day 9: Mock Data & Scaling** (Owner: B)
    - [x] Create Mock Data Generator (10k+ records) to test pipeline throughput.
    - [ ] Verify data persistence in MinIO (Bronze Layer).

- **Day 10: Ingestion Testing & Refinement** (Owner: B & A)
    - [ ] Run full ingestion end-to-end.
    - [ ] Handle edge cases (missing fields, network timeouts).
    - [ ] Review resource usage per container.

---

### Week 3: Data Processing "Silver/Gold Layer" (Days 11-15)
**Goal:** Clean, Enrich, and Warehouse the data.

- **Day 11: Spark Job - Cleaning** (Owner: C)
    - [ ] Setup PySpark Job to read `raw` Parquet.
    - [ ] Implement cleaning logic: Salary Parsing (Text to Int), Location Standardization.

- **Day 12: Spark Job - Extraction & Transformation** (Owner: C)
    - [ ] Implement NLP/Regex extraction for Skills (e.g., extract "React" from "ReactJS experience").
    - [ ] Deduplication logic (Identical Job ID/Title+Company).
    - [ ] Write result to MinIO `silver` bucket.

- **Day 13: Spark Job - Warehouse Loading** (Owner: C)
    - [ ] Develop logic to read `silver` data and Upsert into PostgreSQL (`Fact_Jobs`, `Dims`).
    - [ ] Handle Foreign Key integrity (Create Service for Dims if missing).

- **Day 14: Data Quality Framework** (Owner: A & C)
    - [ ] Implement checks: Null constraints, Allowable values for Salaries.
    - [ ] Set up "Dead Letter Queue" or Error Table for bad data.

- **Day 15: Pipeline Integration Test** (Owner: All)
    - [ ] Run: Crawler -> MinIO Raw -> Spark Processing -> Postgres.
    - [ ] Verify data accuracy in PostgreSQL.

---

### Week 4: Analytics, Orchestration & Monitoring (Days 16-20)
**Goal:** Schedule, Visualize, and Monitor.

- **Day 16: Airflow Orchestration** (Owner: A)
    - [ ] Develop `recruitment_etl_daily` DAG.
    - [ ] Define dependencies: Ingestion >> Processing >> Warehousing.
    - [ ] Configure Sensors/Timeouts.

- **Day 17: Visualization Setup** (Owner: D)
    - [ ] Connect Apache Superset to PostgreSQL Data Warehouse.
    - [ ] Define semantic layer (Datasets, Computed Columns).

- **Day 18: Dashboard Building** (Owner: D)
    - [ ] Build Charts: Average Salary by Skill, Remote Work Trends, Jobs by City.
    - [ ] Assemble "Recruitment Market Intelligence" Dashboard.

- **Day 19: Advanced Query & Monitoring** (Owner: D & A)
    - [ ] (Optional) Configure Trino for federated queries (MinIO + Postgres).
    - [ ] Setup Prometheus scraping for Airflow/Spark.
    - [ ] Create Grafana Health Dashboard.

- **Day 20: Final Polish & Demo** (Owner: All)
    - [ ] Documentation (README, Architecture Diagram).
    - [ ] Final generic bug fixes.
    - [ ] Recording Demo Video.

---

## 4. Next Actions (Immediate: Day 1)
1.  **Member A:** Initialize Git and create the `docker-compose.yml` for Core Infrastructure.
2.  **Member C & D:** Schedule a schema brainstorming session.
3.  **Member B:** Install Playwright and perform a test fetch.
