from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
import boto3
import json
import io
from sqlalchemy import create_engine
import os

# --- Configurations ---
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
BUCKET_NAME = "bronze-layer"

POSTGRES_CONN = "postgresql+psycopg2://airflow:airflow@postgres:5432/airflow"

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def generate_and_upload_data(**kwargs):
    """Generates fake data and uploads to MinIO."""
    # 1. Generate Data
    data = [
        {"timestamp": datetime.now().isoformat(), "price": 100},
        {"timestamp": datetime.now().isoformat(), "price": 250},
        {"timestamp": datetime.now().isoformat(), "price": 99.99}
    ]
    df = pd.DataFrame(data)
    print(f"Generated data:\n{df}")
    
    # 2. Connect to MinIO
    s3 = boto3.client('s3',
                      endpoint_url=MINIO_ENDPOINT,
                      aws_access_key_id=MINIO_ACCESS_KEY,
                      aws_secret_access_key=MINIO_SECRET_KEY)
    
    # 3. Create Bucket if not exists
    try:
        s3.create_bucket(Bucket=BUCKET_NAME)
    except Exception as e:
        print(f"Bucket might already exist: {e}")
        
    # 4. Upload Data
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    file_name = f"dummy_data_{kwargs['ds']}_{kwargs['ts_nodash']}.csv"
    
    s3.put_object(Bucket=BUCKET_NAME, Key=file_name, Body=csv_buffer.getvalue())
    print(f"Uploaded {file_name} to MinIO bucket {BUCKET_NAME}")
    
    # Pass filename to next task
    return file_name

def read_minio_write_postgres(**kwargs):
    """Reads data from MinIO and writes to Postgres."""
    ti = kwargs['ti']
    file_name = ti.xcom_pull(task_ids='generate_data')
    
    # 1. Read from MinIO
    s3 = boto3.client('s3',
                      endpoint_url=MINIO_ENDPOINT,
                      aws_access_key_id=MINIO_ACCESS_KEY,
                      aws_secret_access_key=MINIO_SECRET_KEY)
    
    obj = s3.get_object(Bucket=BUCKET_NAME, Key=file_name)
    df = pd.read_csv(obj['Body'])
    print(f"Read data from MinIO:\n{df}")
    
    # 2. Write to Postgres
    engine = create_engine(POSTGRES_CONN)
    table_name = "smoke_test_results"
    df.to_sql(table_name, engine, if_exists='append', index=False)
    print(f"Wrote data to Postgres table {table_name}")

with DAG('smoke_test_pipeline',
         default_args=default_args,
         schedule_interval='@once',
         catchup=False) as dag:

    t1 = PythonOperator(
        task_id='generate_data',
        python_callable=generate_and_upload_data,
        provide_context=True
    )

    t2 = PythonOperator(
        task_id='load_to_postgres',
        python_callable=read_minio_write_postgres,
        provide_context=True
    )

    t1 >> t2
