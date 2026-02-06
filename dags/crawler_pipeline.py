from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import os
import sys

# Add parent dir to sys.path to resolve utils import if needed, 
# though Airflow adds DAGs folder to path automatically.
from utils.time_parser import parse_time_string

# Define default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    'recruitment_crawler_pipeline',
    default_args=default_args,
    description='Pipeline to crawl recruitment data from ITviec and TopCV',
    schedule_interval=parse_time_string('2m'),
    catchup=False,
    tags=['crawler', 'recruitment'],
) as dag:

    # Task to crawl ITviec
    # We set CRAWLER_AUTOMATED to true to skip manual login wait
    crawl_itviec = BashOperator(
        task_id='crawl_itviec',
        bash_command='python /opt/airflow/scripts/crawler/itviec_crawler.py',
        env={
            **os.environ,
            'CRAWLER_AUTOMATED': 'true',
            'KAFKA_BOOTSTRAP_SERVERS': 'kafka:9092',
            'SELENIUM_REMOTE_URL': 'http://chrome:4444/wd/hub'
        }
    )

    # Task to crawl TopCV
    crawl_topcv = BashOperator(
        task_id='crawl_topcv',
        bash_command='python /opt/airflow/scripts/crawler/topcv_crawler.py',
        env={
            **os.environ,
            'KAFKA_BOOTSTRAP_SERVERS': 'kafka:9092'
        }
    )

    # You can set dependencies if needed (e.g. run in parallel or sequence)
    # Here we run them in parallel
    [crawl_itviec, crawl_topcv]
