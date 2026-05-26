# DataForge ETL

## What it does

DataForge ETL is a production-style data pipeline that collects data from multiple sources (CSV files, JSON files, and a mock API), cleans and validates it, transforms it into structured formats, loads it into a PostgreSQL database, and archives the original raw data to AWS S3.

It simulates how real-world data engineering systems move data from messy inputs into reliable, query-ready tables for analytics and reporting.

---

## How it works

The system follows a staged ETL workflow orchestrated by Apache Airflow:

1. **Data ingestion**
   - Reads data from CSV files, JSON files, and an external/mock API
   - Each source is handled in parallel pipelines

2. **Validation**
   - Checks data quality rules such as missing values, invalid formats, and out-of-range values
   - Logs any violations into a dedicated database table for auditing

3. **Transformation**
   - Cleans and normalizes raw data
   - Converts it into structured, database-ready records

4. **Loading**
   - Batch inserts transformed data into PostgreSQL
   - Uses upsert logic to avoid duplicates and ensure consistency

5. **Archival**
   - Stores original raw files in AWS S3 for long-term retention
   - Falls back to local storage in development mode

Airflow schedules and manages these steps as DAGs (Directed Acyclic Graphs), ensuring retries, ordering, and monitoring of every run.

---

## Tech stack

| Layer | Technology |
|------|------------|
| Workflow orchestration | Apache Airflow |
| Backend logic | Python |
| Data processing | Pandas |
| Database | PostgreSQL |
| Cloud storage | AWS S3 (boto3) |
| Containerization | Docker + Docker Compose |
| DB connectivity | psycopg2 |
| Scheduling & monitoring | Airflow Scheduler + Web UI |