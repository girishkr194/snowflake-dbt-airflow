from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'hariom',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id='day2_simple_dag',
    default_args=default_args,
    description='Day 2 — simple 3-task pipeline with scheduling',
    schedule='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['day2', 'basic'],
) as dag:

    def extract():
        print("Extracting data from source...")
        return "raw_data"

    def transform():
        print("Transforming data...")
        return "clean_data"

    def load():
        print("Loading data to destination...")

    task_extract = PythonOperator(
        task_id='extract',
        python_callable=extract,
    )

    task_transform = PythonOperator(
        task_id='transform',
        python_callable=transform,
    )

    task_load = PythonOperator(
        task_id='load',
        python_callable=load,
    )

    task_notify = BashOperator(
        task_id='notify',
        bash_command='echo "Pipeline finished at $(date)"',
    )

    task_extract >> task_transform >> task_load >> task_notify
