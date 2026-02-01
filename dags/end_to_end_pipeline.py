from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import json
import random
import time
from kafka import KafkaProducer, KafkaConsumer
import boto3
import io
import pandas as pd
from sqlalchemy import create_engine

# --- Configurations ---
KAFKA_BOOTSTRAP_SERVERS = ['kafka:9092']
KAFKA_TOPIC = 'recruitment_data'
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

def generate_and_produce_data(**kwargs):
    """Generates random mock data and sends it to Kafka."""
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    # Generate 100 random records
    for i in range(100):
        data = {
            'age': random.randint(18, 65),
            'income': random.randint(500, 10000) * 10,
            'timestamp': datetime.now().isoformat(),
            'id': i
        }
        producer.send(KAFKA_TOPIC, data)
        # time.sleep(0.01) # Simulate some delay if needed
        
    producer.flush()
    print("Produced 100 records to Kafka.")

def consume_and_upload_to_minio(**kwargs):
    """Consumes data from Kafka and uploads it to MinIO as a JSON/CSV file."""
    # Create consumer
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id='minio_dumper',
        value_deserializer=lambda x: json.loads(x.decode('utf-8')),
        consumer_timeout_ms=5000 # Stop if no message for 5 seconds
    )
    
    records = []
    print("Starting to consume messages...")
    for message in consumer:
        records.append(message.value)
    
    print(f"Consumed {len(records)} records.")
    
    if not records:
        print("No records found to upload.")
        return None

    # Connect to MinIO
    s3 = boto3.client('s3',
                      endpoint_url=MINIO_ENDPOINT,
                      aws_access_key_id=MINIO_ACCESS_KEY,
                      aws_secret_access_key=MINIO_SECRET_KEY)
    
    # Ensure bucket exists
    try:
        s3.create_bucket(Bucket=BUCKET_NAME)
    except Exception:
        pass # Bucket likely exists
        
    # Convert to DataFrame and CSV
    df = pd.DataFrame(records)
    csv_buffer = io.StringIO()
    df.to_csv(csv_buffer, index=False)
    
    file_name = f"recruitment_data_{kwargs['ds']}_{kwargs['ts_nodash']}.csv"
    
    s3.put_object(Bucket=BUCKET_NAME, Key=file_name, Body=csv_buffer.getvalue())
    print(f"Uploaded {file_name} to MinIO bucket {BUCKET_NAME}")
    
    return file_name

def load_minio_to_postgres(**kwargs):
    """Reads the CSV from MinIO and loads it into PostgreSQL."""
    ti = kwargs['ti']
    file_name = ti.xcom_pull(task_ids='consume_kafka_to_minio')
    
    if not file_name:
        print("No file name received from previous task.")
        return

    # Read from MinIO
    s3 = boto3.client('s3',
                      endpoint_url=MINIO_ENDPOINT,
                      aws_access_key_id=MINIO_ACCESS_KEY,
                      aws_secret_access_key=MINIO_SECRET_KEY)
    
    try:
        obj = s3.get_object(Bucket=BUCKET_NAME, Key=file_name)
        df = pd.read_csv(obj['Body'])
        print(f"Read {len(df)} rows from MinIO.")
        
        # Write to Postgres
        engine = create_engine(POSTGRES_CONN)
        table_name = "random_recruitment_data"
        df.to_sql(table_name, engine, if_exists='append', index=False)
        print(f"Loaded data into Postgres table: {table_name}")
        
    except Exception as e:
        print(f"Error loading to Postgres: {e}")
        raise

with DAG('end_to_end_data_pipeline',
         default_args=default_args,
         schedule_interval='@daily',
         catchup=False) as dag:

    t1 = PythonOperator(
        task_id='generate_produce_data',
        python_callable=generate_and_produce_data,
        provide_context=True
    )

    t2 = PythonOperator(
        task_id='consume_kafka_to_minio',
        python_callable=consume_and_upload_to_minio,
        provide_context=True
    )

    t3 = PythonOperator(
        task_id='load_minio_to_postgres',
        python_callable=load_minio_to_postgres,
        provide_context=True
    )

    t1 >> t2 >> t3
