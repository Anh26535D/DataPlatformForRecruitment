from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG('random_data_generator',
         default_args=default_args,
         description='Runs the random data generator script',
         schedule_interval='@daily',
         catchup=False) as dag:

    run_script = BashOperator(
        task_id='run_random_data_script',
        bash_command='python /opt/airflow/scripts/random_data_generator.py',
    )
