from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from datetime import datetime, timedelta
import json
import os
import logging

log = logging.getLogger(__name__)

BASE_DIR = '/tmp/airflow_taskgroup'
RAW_FILE = f'{BASE_DIR}/raw.json'
CLEAN_FILE = f'{BASE_DIR}/clean.json'
ENRICHED_FILE = f'{BASE_DIR}/enriched.json'

default_args = {
    'owner': 'hariom',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# ── Task functions ─────────────────────────────────────────────────────────────

def extract():
    os.makedirs(BASE_DIR, exist_ok=True)
    orders = [
        {'order_id': 1, 'customer': 'Alice',  'product': 'Laptop', 'amount': 1200, 'status': 'delivered'},
        {'order_id': 2, 'customer': 'Bob',    'product': 'Phone',  'amount': 800,  'status': 'pending'},
        {'order_id': 3, 'customer': None,     'product': 'Tablet', 'amount': 500,  'status': 'delivered'},
        {'order_id': 4, 'customer': 'Diana',  'product': 'Laptop', 'amount': 1200, 'status': 'returned'},
        {'order_id': 5, 'customer': 'Eve',    'product': 'Phone',  'amount': 800,  'status': 'delivered'},
        {'order_id': 6, 'customer': 'Eve',    'product': 'Phone',  'amount': 800,  'status': 'delivered'},
    ]
    with open(RAW_FILE, 'w') as f:
        json.dump(orders, f)
    log.info(f"Extracted {len(orders)} orders → {RAW_FILE}")


def validate():
    with open(RAW_FILE) as f:
        orders = json.load(f)
    nulls = [o for o in orders if not o.get('customer')]
    log.warning(f"Validation: {len(orders)} total, {len(nulls)} null-customer rows found")


def clean():
    with open(RAW_FILE) as f:
        orders = json.load(f)
    seen = set()
    cleaned = []
    for o in orders:
        if not o.get('customer'):
            continue
        key = (o['customer'], o['product'], o['amount'])
        if key in seen:
            continue
        seen.add(key)
        cleaned.append(o)
    with open(CLEAN_FILE, 'w') as f:
        json.dump(cleaned, f)
    log.info(f"Clean: {len(orders)} in → {len(cleaned)} out")


def transform():
    with open(CLEAN_FILE) as f:
        orders = json.load(f)
    for o in orders:
        o['amount_usd']     = round(o['amount'] * 1.0, 2)
        o['is_completed']   = o['status'] == 'delivered'
        o['customer_upper'] = o['customer'].upper()
        o['category']       = 'Electronics'
        o['high_value']     = o['amount'] >= 1000
    with open(ENRICHED_FILE, 'w') as f:
        json.dump(orders, f)
    log.info(f"Transform: enriched {len(orders)} records → {ENRICHED_FILE}")


def load_snowflake():
    with open(ENRICHED_FILE) as f:
        orders = json.load(f)
    log.info("Loading to Snowflake (simulated)...")
    for o in orders:
        log.info(f"  Snowflake INSERT: order_id={o['order_id']} customer={o['customer_upper']} amount={o['amount_usd']}")
    log.info(f"Snowflake: {len(orders)} records loaded")


def load_s3():
    with open(ENRICHED_FILE) as f:
        orders = json.load(f)
    s3_path = f"s3://my-bucket/orders/enriched_{datetime.now().strftime('%Y%m%d')}.json"
    log.info(f"Writing {len(orders)} records to {s3_path} (simulated)")
    log.info("S3 upload complete")


def verify():
    with open(ENRICHED_FILE) as f:
        orders = json.load(f)
    delivered = sum(1 for o in orders if o['is_completed'])
    revenue = sum(o['amount_usd'] for o in orders if o['is_completed'])
    log.info(
        f"\n{'='*40}\n"
        f"LOAD VERIFICATION\n"
        f"{'='*40}\n"
        f"Total records  : {len(orders)}\n"
        f"Delivered      : {delivered}\n"
        f"Revenue        : ${revenue:,.2f}\n"
        f"{'='*40}"
    )


with DAG(
    dag_id='day3_taskgroup_demo',
    default_args=default_args,
    description='Day 3 — TaskGroup: group related tasks into collapsible UI boxes',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['day3', 'taskgroup'],
) as dag:

    # ── Group 1: Ingestion ─────────────────────────────────────────────────────
    # In Graph view: one collapsible box labelled "ingestion_group"
    with TaskGroup('ingestion_group') as ingestion_group:
        t_extract  = PythonOperator(task_id='extract',  python_callable=extract)
        t_validate = PythonOperator(task_id='validate', python_callable=validate)
        t_clean    = PythonOperator(task_id='clean',    python_callable=clean)
        # Dependencies inside the group
        t_extract >> t_validate >> t_clean

    # ── Standalone task between the two groups ─────────────────────────────────
    t_transform = PythonOperator(task_id='transform', python_callable=transform)

    # ── Group 2: Loading ───────────────────────────────────────────────────────
    # Parallel loads to Snowflake and S3, then verify
    with TaskGroup('loading_group') as loading_group:
        t_sf     = PythonOperator(task_id='load_snowflake', python_callable=load_snowflake)
        t_s3     = PythonOperator(task_id='load_s3',        python_callable=load_s3)
        t_verify = BashOperator(
            task_id='verify',
            bash_command=f'wc -c {ENRICHED_FILE} && echo "Enriched file verified"',
        )
        # load_snowflake and load_s3 run in parallel, then verify
        [t_sf, t_s3] >> t_verify

    # ── Group-level dependencies ───────────────────────────────────────────────
    # Set at group level — Airflow wires all exit tasks of one group
    # to all entry tasks of the next group automatically
    ingestion_group >> t_transform >> loading_group
