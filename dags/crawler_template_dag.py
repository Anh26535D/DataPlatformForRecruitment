from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import os

"""
TEMPLATE CRAWLER DAG
--------------------
This is a template for creating new crawler DAGs.
Replace 'TEMPLATE_NAME' and 'script_path' with your specific values.
"""

# 1. Define Default Arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# 2. Define the DAG context
with DAG(
    'crawler_template_dag', # Unique identifier for the DAG
    default_args=default_args,
    description='Template DAG for crawling jobs',
    schedule_interval='@daily', # Cron expression or preset
    catchup=False,
    tags=['template', 'crawler'],
) as dag:

    # 3. Define the Tasks
    # Example: Running a python script located in the scripts volume
    
    # Path to your script inside the container
    SCRIPT_PATH = '/opt/airflow/scripts/crawler/template_crawler.py'
    
    run_crawler = BashOperator(
        task_id='run_template_crawler',
        bash_command=f'python {SCRIPT_PATH}',
        env={
            **os.environ,
            'CRAWLER_AUTOMATED': 'true', # Example env var for automation
            'KAFKA_BOOTSTRAP_SERVERS': 'kafka:9092'
        }
    )

    # 4. Define Dependencies
    # run_crawler >> next_task
