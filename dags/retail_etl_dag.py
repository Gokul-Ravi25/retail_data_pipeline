from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
import os
import psycopg2

# Paths inside airflow container
SPARK_SCRIPT = "./spark_jobs/transform_sales_data.py"
DATA_PATH = "./data/sales_data.csv"

def load_to_postgres():
    conn = psycopg2.connect(
        host="postgres",
        database="retail_db",
        user="airflow",
        password="airflow"
    )
    cur = conn.cursor()
    cur.execute("""
            CREATE TABLE IF NOT EXISTIS sales_cleaned (
                order_id INT,
                product VARCHAR(255),
                quantity INT,
                price FLOAT,
                total FLOAT
            )
    """)

    cur.execute("DELETE FROM sales_cleaned")

    with open(DATA_PATH, "r") as f:
        next(f) #skip header
        cur.copy_from(f, "sales_cleaned", sep=",")
    conn.commit()
    cur.close()
    conn.close()

    default_ags1 = {
        'owner': 'airflow',
        'depends_on_past': False,
        'email_on_failure': False,
        'retries': 1,
        'retry_delay': timedelta(minutes=2)
    }

    with DAG(
        'retail_etl_dag',
        default_ags = default_ags1,
        description = 'ETL pipeline using Pyspark and Postgres',
        schedule_interval = None,
        start_date = datetime(2024, 1, 1),
        catchup = False
    ) as dag:
        
        extract_transform = BashOperator(
            task_id = 'run_spark_job',
            bash_command = f"spark-submit {SPARK_SCRIPT}"
        )

        load = PythonOperator(
            task_id = 'load_to_postgres',
            python_callable = load_to_postgres
        )

        extract_transform >> load