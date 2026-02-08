from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import os

# Import hàm parse time của bạn
from utils.time_parser import parse_time_string

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    'recruitment_etl_pipeline',
    default_args=default_args,
    description='ETL Pipeline: MinIO (Raw) -> Process -> Postgres (Clean)',
    schedule_interval=parse_time_string('5m'), # Chạy mỗi 5 phút
    catchup=False,
    tags=['etl', 'cleaning', 'minio', 'postgres'],
) as dag:

    # Task: Chạy script xử lý dữ liệu
    run_etl_process = BashOperator(
        task_id='process_and_load_data',
        # Gọi file script nằm trong folder scripts đã được mount
        bash_command='python /opt/airflow/scripts/processing/process.py',
        
        # Truyền biến môi trường vào để script bên trong kết nối được DB
        env={
            **os.environ,
            # Cấu hình MinIO
            'MINIO_ENDPOINT': 'http://minio:9000',
            'MINIO_ACCESS_KEY': 'minio_admin',
            'MINIO_SECRET_KEY': 'minio_admin',
            'BUCKET_NAME': 'bronze-layer',
            
            # Cấu hình Postgres
            'POSTGRES_USER': 'postgres_admin',
            'POSTGRES_PASSWORD': 'postgres_admin',
            'POSTGRES_DB': 'recruitment_dw',
            'POSTGRES_HOST': 'postgres',
            'POSTGRES_PORT': '5432'
        }
    )

    run_etl_process