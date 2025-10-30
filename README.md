# retail_data_pipeline

Retail Sales Data Pipeline (ETL with Airflow, PySpark &amp; PostgreSQL)

## 🧩 Architecture Overview

Raw Data Source: CSV file with retail transactions (e.g., sales_data.csv)

Airflow DAG: Orchestrates the pipeline

Step 1 → Extract (read CSV)

Step 2 → Transform (PySpark)

Step 3 → Load (write to Postgres)

PySpark Container: Runs transformations (cleaning, aggregations)

Postgres Container: Stores transformed data

Airflow UI: To monitor jobs

## 🐳 Docker Setup

We’ll use a multi-container Docker Compose file:

airflow (scheduler + webserver + worker)

postgres (data warehouse)

pyspark (ETL job container)

spark-master and spark-worker (optional for distributed mode)
