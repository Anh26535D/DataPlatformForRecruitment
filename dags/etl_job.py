from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import boto3
import pandas as pd
from sqlalchemy import create_engine
import io

import os
from utils.time_parser import parse_time_string

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minio_admin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minio_admin")
BUCKET_NAME = "bronze-layer"
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres_admin")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres_admin")
POSTGRES_DB = os.getenv("POSTGRES_DB", "recruitment_dw")
POSTGRES_CONN = f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}@postgres:5432/{POSTGRES_DB}"

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def list_latest_file_and_load(**kwargs):
    """Finds the latest file in MinIO and loads it."""
    s3 = boto3.client('s3',
                      endpoint_url=MINIO_ENDPOINT,
                      aws_access_key_id=MINIO_ACCESS_KEY,
                      aws_secret_access_key=MINIO_SECRET_KEY)
    
    # List objects
    response = s3.list_objects_v2(Bucket=BUCKET_NAME)
    if 'Contents' not in response:
        print("No files found in bucket.")
        return

    # Sort by LastModified to get latest
    objects = sorted(response['Contents'], key=lambda obj: obj['LastModified'], reverse=True)
    latest_file = objects[0]['Key']
    print(f"Latest file found: {latest_file}")
    
    # Read content
    obj = s3.get_object(Bucket=BUCKET_NAME, Key=latest_file)
    df = pd.read_csv(obj['Body'])
    print(f"Read {len(df)} rows from {latest_file}.")

    # Rename columns to match new schema
    df.rename(columns={
        'job_title': 'job_title', 
        'company': 'company_name',
        'salary_min': 'salary_min',
        'salary_max': 'salary_max',
        'yrs_of_exp_min': 'experience_years_min',
        'job_city': 'locations',
        'requirements_full': 'job_requirements',
        'url': 'source_url',
        'crawled_at': 'crawled_at',
        'source': 'platform_source'
    }, inplace=True)
    
    # Write to Postgres
    engine = create_engine(POSTGRES_CONN)
    table_name = "job_postings"
    df.to_sql(table_name, engine, if_exists='append', index=False)
    print(f"Loaded data into Postgres table: {table_name}")

with DAG('etl_job',
         default_args=default_args,
         schedule_interval=parse_time_string('5m'),
         catchup=False) as dag:

    t3 = PythonOperator(
        task_id='load_minio_to_postgres',
        python_callable=list_latest_file_and_load,
        provide_context=True
    )
