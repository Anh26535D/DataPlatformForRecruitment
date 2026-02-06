from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import json
from kafka import KafkaConsumer
import boto3
import io
import pandas as pd

import os
from utils.time_parser import parse_time_string

KAFKA_BOOTSTRAP_SERVERS = ['kafka:9092']
KAFKA_TOPIC = 'recruitment_data'
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minio_admin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minio_admin")
BUCKET_NAME = "bronze-layer"

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def consume_and_upload_to_minio(**kwargs):
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='minio_dumper',
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        consumer_timeout_ms=5000 
    )
    
    records = []
    print("Starting to consume messages...")
    for message in consumer:
        records.append(message.value)
    
    print(f"Consumed {len(records)} records.")
    
    if not records:
        print("No records found to upload.")
        return None

    s3 = boto3.client('s3',
                      endpoint_url=MINIO_ENDPOINT,
                      aws_access_key_id=MINIO_ACCESS_KEY,
                      aws_secret_access_key=MINIO_SECRET_KEY)
    
    try:
        s3.create_bucket(Bucket=BUCKET_NAME)
    except Exception:
        pass
        
    df = pd.DataFrame(records)
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    
    file_name = f"recruitment_data_{kwargs['ds']}_{kwargs['ts_nodash']}.csv"
    
    s3.put_object(Bucket=BUCKET_NAME, Key=file_name, Body=csv_buffer.getvalue())
    print(f"Uploaded {file_name} to MinIO bucket {BUCKET_NAME}")
    
    # Push file name to XCom if we were triggering another DAG, 
    # but since this is separate, we might rely on the file existence or a Sensor in the downstream DAG.
    return file_name

with DAG('ingestion_job',
         default_args=default_args,
         schedule_interval=parse_time_string('3m'),
         catchup=False) as dag:

    t2 = PythonOperator(
        task_id='consume_kafka_to_minio',
        python_callable=consume_and_upload_to_minio,
        provide_context=True
    )
