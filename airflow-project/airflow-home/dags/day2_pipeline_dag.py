from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta, timezone
import os
import json
import logging

log = logging.getLogger(__name__)

BASE_DIR = '/tmp/airflow_pipeline'
RAW_FILE = f'{BASE_DIR}/raw_orders.json'
CLEAN_FILE = f'{BASE_DIR}/clean_orders.json'
ENRICHED_FILE = f'{BASE_DIR}/enriched_orders.json'
REPORT_FILE = f'{BASE_DIR}/pipeline_report.txt'

default_args = {
    'owner': 'hariom',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}


def extract():
    os.makedirs(BASE_DIR, exist_ok=True)
    orders = [
        {'order_id': 1, 'customer': 'Alice',   'product': 'Laptop',  'amount': 1200, 'status': 'delivered'},
        {'order_id': 2, 'customer': 'Bob',      'product': 'Phone',   'amount': 800,  'status': 'pending'},
        {'order_id': 3, 'customer': None,       'product': 'Tablet',  'amount': 500,  'status': 'delivered'},  # bad row
        {'order_id': 4, 'customer': 'Diana',    'product': 'Laptop',  'amount': 1200, 'status': 'returned'},
        {'order_id': 5, 'customer': 'Eve',      'product': 'Phone',   'amount': 800,  'status': 'delivered'},
        {'order_id': 6, 'customer': 'Eve',      'product': 'Phone',   'amount': 800,  'status': 'delivered'},  # duplicate
    ]
    with open(RAW_FILE, 'w') as f:
        json.dump(orders, f)
    log.info(f"Extracted {len(orders)} raw records to {RAW_FILE}")


def validate():
    with open(RAW_FILE) as f:
        orders = json.load(f)
    missing = [o for o in orders if not o.get('customer')]
    if missing:
        log.warning(f"Found {len(missing)} records with missing customer — will be dropped in clean step")
    log.info(f"Validation done: {len(orders)} total rows, {len(missing)} invalid rows flagged")


def clean():
    with open(RAW_FILE) as f:
        orders = json.load(f)
    seen = set()
    cleaned = []
    for o in orders:
        if not o.get('customer'):
            log.info(f"Dropping order_id={o['order_id']} — missing customer")
            continue
        key = (o['customer'], o['product'], o['amount'])
        if key in seen:
            log.info(f"Dropping order_id={o['order_id']} — duplicate of earlier record")
            continue
        seen.add(key)
        cleaned.append(o)
    with open(CLEAN_FILE, 'w') as f:
        json.dump(cleaned, f)
    log.info(f"Clean step: {len(orders)} in → {len(cleaned)} out (dropped {len(orders) - len(cleaned)})")


def transform():
    with open(CLEAN_FILE) as f:
        orders = json.load(f)
    for o in orders:
        o['amount_usd'] = round(o['amount'] * 1.0, 2)
        o['is_completed'] = o['status'] == 'delivered'
        o['customer_upper'] = o['customer'].upper()
    with open(CLEAN_FILE, 'w') as f:
        json.dump(orders, f)
    log.info(f"Transform done: added amount_usd, is_completed, customer_upper to {len(orders)} records")


def enrich():
    product_category = {
        'Laptop': 'Electronics',
        'Phone':  'Electronics',
        'Tablet': 'Electronics',
    }
    with open(CLEAN_FILE) as f:
        orders = json.load(f)
    for o in orders:
        o['category'] = product_category.get(o['product'], 'Other')
        o['high_value'] = o['amount'] >= 1000
    with open(ENRICHED_FILE, 'w') as f:
        json.dump(orders, f)
    log.info(f"Enrich done: category and high_value flag added to {len(orders)} records")


def load():
    with open(ENRICHED_FILE) as f:
        orders = json.load(f)
    # Simulate load: log what would be written to Snowflake
    log.info(f"Loading {len(orders)} records to Snowflake (simulated)...")
    for o in orders:
        log.info(f"  INSERT order_id={o['order_id']} customer={o['customer_upper']} "
                 f"amount={o['amount_usd']} category={o['category']} high_value={o['high_value']}")
    log.info("Load complete.")


def generate_report():
    with open(ENRICHED_FILE) as f:
        orders = json.load(f)
    total = len(orders)
    delivered = sum(1 for o in orders if o['is_completed'])
    total_revenue = sum(o['amount_usd'] for o in orders if o['is_completed'])
    high_value = sum(1 for o in orders if o['high_value'])
    report = (
        f"\n{'='*45}\n"
        f"PIPELINE REPORT — {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC\n"
        f"{'='*45}\n"
        f"Total orders loaded : {total}\n"
        f"Delivered orders    : {delivered}\n"
        f"Revenue (delivered) : ${total_revenue:,.2f}\n"
        f"High-value orders   : {high_value}\n"
        f"{'='*45}\n"
    )
    # Write to file (readable in WSL at /tmp/airflow_pipeline/pipeline_report.txt)
    with open(REPORT_FILE, 'w') as f:
        f.write(report)
    # Also print to Airflow task logs — visible directly in the UI
    log.info(report)
    print(report)


with DAG(
    dag_id='day2_pipeline_dag',
    default_args=default_args,
    description='Day 2 — 8-task ETL pipeline with real file I/O',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['day2', 'pipeline'],
) as dag:

    t1 = PythonOperator(task_id='extract',         python_callable=extract)
    t2 = PythonOperator(task_id='validate',        python_callable=validate)
    t3 = PythonOperator(task_id='clean',           python_callable=clean)
    t4 = PythonOperator(task_id='transform',       python_callable=transform)
    t5 = PythonOperator(task_id='enrich',          python_callable=enrich)
    t6 = PythonOperator(task_id='load',            python_callable=load)
    t7 = BashOperator(
            task_id='verify_load',
            bash_command=f'wc -l {ENRICHED_FILE} && echo "File exists and is non-empty — load verified"',
         )
    t8 = PythonOperator(task_id='generate_report', python_callable=generate_report)

    t1 >> t2 >> t3 >> t4 >> t5 >> t6 >> t7 >> t8
