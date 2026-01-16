# Data Pipelines with Apache Airflow (Local Setup)

## Project Overview
This project builds automated and monitored data pipelines using Apache Airflow running locally to populate an Amazon Redshift data warehouse.

The Airflow web interface is accessed via http://localhost:8080.

---

## Problem Statement
The objective is to create production-style data pipelines that:
- Extract data from Amazon S3
- Load data into Amazon Redshift
- Apply transformations
- Perform data quality checks
- Are fully automated and monitored

---

## Pipeline Architecture
- Source: Amazon S3
- Orchestration: Apache Airflow (Local installation)
- Destination: Amazon Redshift
- Monitoring: Airflow Web UI (localhost:8080)

---

## DAG Structure
1. Begin execution
2. Stage events data from S3
3. Stage songs data from S3
4. Load fact table (songplays)
5. Load dimension tables
6. Run data quality checks
7. End execution

---

## Technologies Used
- Apache Airflow (Local)
- Amazon Redshift
- Amazon S3
- Python
- Custom Airflow Operators
- PostgreSQL (Airflow metadata database)

---

## How to Run (Local Airflow)
1. Start Airflow services:
   ```bash
   airflow scheduler
   airflow webserver
