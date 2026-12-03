from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import logging
import os

log = logging.getLogger(__name__)

WATCH_FILE = '/tmp/operators_demo/trigger.txt'

default_args = {
    'owner': 'hariom',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# ── 1. PythonOperator ─────────────────────────────────────────────────────────
def run_python():
    log.info("PythonOperator: runs any Python function you write.")
    log.info("Use it for data processing, API calls, DB queries, etc.")

# ── 2. BashOperator ───────────────────────────────────────────────────────────
# Defined inline in the DAG below — runs a shell command directly.

# ── 3. BranchPythonOperator ───────────────────────────────────────────────────
def choose_branch():
    hour = datetime.now().hour
    log.info(f"BranchPythonOperator: current hour is {hour}")
    if hour < 12:
        log.info("Routing to → morning_task")
        return 'morning_task'
    else:
        log.info("Routing to → afternoon_task")
        return 'afternoon_task'

def morning_task():
    log.info("Morning branch selected — running morning logic.")

def afternoon_task():
    log.info("Afternoon branch selected — running afternoon logic.")

# ── 4. FileSensor ─────────────────────────────────────────────────────────────
# Waits until a file appears on disk before moving forward.
# We create the file in a prior step so the sensor succeeds quickly.

def create_trigger_file():
    os.makedirs('/tmp/operators_demo', exist_ok=True)
    with open(WATCH_FILE, 'w') as f:
        f.write("ready")
    log.info(f"FileSensor demo: created {WATCH_FILE} — sensor will now pass.")

# ── 5. EmptyOperator (formerly DummyOperator) ─────────────────────────────────
# Does nothing — used as a placeholder, checkpoint, or join point in a graph.

# ── XCom push/pull via PythonOperator ─────────────────────────────────────────
def push_xcom(**context):
    value = "hello_from_task_A"
    context['ti'].xcom_push(key='my_message', value=value)
    log.info(f"XCom push: sent '{value}'")

def pull_xcom(**context):
    value = context['ti'].xcom_pull(task_ids='xcom_push_task', key='my_message')
    log.info(f"XCom pull: received '{value}'")
    log.info("XCom lets tasks share data with each other via the metadata DB.")


with DAG(
    dag_id='day2_operators_demo',
    default_args=default_args,
    description='Demo of 6 different Airflow operators in one DAG',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['day2', 'operators'],
) as dag:

    # ── START checkpoint (EmptyOperator) ──────────────────────────────────────
    start = EmptyOperator(
        task_id='start',
        # EmptyOperator: marks the beginning/end of a pipeline or a join point.
        # Does nothing by itself — purely structural.
    )

    # ── PythonOperator ────────────────────────────────────────────────────────
    python_task = PythonOperator(
        task_id='python_task',
        python_callable=run_python,
        # Runs any Python function. Most common operator in real pipelines.
    )

    # ── BashOperator ─────────────────────────────────────────────────────────
    bash_task = BashOperator(
        task_id='bash_task',
        bash_command=(
            'echo "BashOperator: runs shell commands directly." && '
            'echo "System: $(uname -a)" && '
            'echo "Python version: $(python3 --version)" && '
            'mkdir -p /tmp/operators_demo && echo "done" > /tmp/operators_demo/bash_output.txt'
        ),
        # Useful for running scripts, CLI tools, dbt, spark-submit, etc.
    )

    # ── Create file so FileSensor can find it ─────────────────────────────────
    create_file = PythonOperator(
        task_id='create_trigger_file',
        python_callable=create_trigger_file,
    )

    # ── FileSensor ────────────────────────────────────────────────────────────
    file_sensor = FileSensor(
        task_id='file_sensor',
        filepath=WATCH_FILE,
        poke_interval=10,   # check every 10 seconds
        timeout=120,        # give up after 2 minutes
        mode='poke',
        # Waits (pokes) until the file exists. Use sensors to wait for
        # external events: a file landing, an API response, another DAG finishing.
    )

    # ── BranchPythonOperator ──────────────────────────────────────────────────
    branch = BranchPythonOperator(
        task_id='branch_task',
        python_callable=choose_branch,
        # Returns a task_id (or list). Only that branch runs; others are skipped.
    )

    morning = PythonOperator(task_id='morning_task',   python_callable=morning_task)
    afternoon = PythonOperator(task_id='afternoon_task', python_callable=afternoon_task)

    # ── Join after branch (EmptyOperator as merge point) ─────────────────────
    join = EmptyOperator(
        task_id='join',
        trigger_rule='none_failed_min_one_success',
        # trigger_rule: by default tasks need ALL upstream to succeed.
        # This rule lets join run even when one branch was skipped.
    )

    # ── XCom: push then pull ──────────────────────────────────────────────────
    xcom_push_task = PythonOperator(
        task_id='xcom_push_task',
        python_callable=push_xcom,
        provide_context=True,
        # XCom (cross-communication): store a small value in the metadata DB
        # so a downstream task can read it.
    )

    xcom_pull_task = PythonOperator(
        task_id='xcom_pull_task',
        python_callable=pull_xcom,
        provide_context=True,
    )

    # ── END checkpoint ────────────────────────────────────────────────────────
    end = EmptyOperator(task_id='end')

    # ── Dependency graph ──────────────────────────────────────────────────────
    #
    #  start
    #    ├── python_task
    #    └── bash_task ── create_trigger_file ── file_sensor ── branch_task
    #                                                                ├── morning_task ──┐
    #                                                                └── afternoon_task ┤
    #                                                                                   join ── xcom_push ── xcom_pull ── end
    #
    start >> [python_task, bash_task]
    bash_task >> create_file >> file_sensor >> branch
    branch >> [morning, afternoon] >> join
    [python_task, join] >> xcom_push_task >> xcom_pull_task >> end
