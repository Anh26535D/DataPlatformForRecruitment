from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import json
import random
from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = ['kafka:9092']
KAFKA_TOPIC = 'recruitment_data'

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def generate_and_produce_data(**kwargs):
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    for i in range(100):
        data = {
            'age': random.randint(18, 65),
            'income': random.randint(500, 10000) * 10,
            'timestamp': datetime.now().isoformat(),
            'id': i
        }
        producer.send(KAFKA_TOPIC, data)
        
    producer.flush()
    print("Produced 100 records to Kafka.")

with DAG('producer_job',
         default_args=default_args,
         schedule_interval='@daily',
         catchup=False) as dag:

    t1 = PythonOperator(
        task_id='generate_produce_data',
        python_callable=generate_and_produce_data,
        provide_context=True
    )
