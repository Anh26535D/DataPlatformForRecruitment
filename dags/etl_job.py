from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import boto3
import pandas as pd
from sqlalchemy import create_engine
import io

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
    
    # Write to Postgres
    engine = create_engine(POSTGRES_CONN)
    table_name = "random_recruitment_data"
    df.to_sql(table_name, engine, if_exists='append', index=False)
    print(f"Loaded data into Postgres table: {table_name}")

with DAG('etl_job',
         default_args=default_args,
         schedule_interval='@daily',
         catchup=False) as dag:

    t3 = PythonOperator(
        task_id='load_minio_to_postgres',
        python_callable=list_latest_file_and_load,
        provide_context=True
    )
