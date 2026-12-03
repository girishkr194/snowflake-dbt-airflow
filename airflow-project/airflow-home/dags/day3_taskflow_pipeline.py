from airflow.decorators import dag, task
from datetime import datetime, timedelta
import logging

log = logging.getLogger(__name__)

default_args = {
    'owner': 'hariom',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}


@dag(
    dag_id='day3_taskflow_pipeline',
    default_args=default_args,
    description='Day 3 — TaskFlow API: return values flow as XCom automatically',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['day3', 'taskflow'],
)
def taskflow_pipeline():

    @task
    def extract() -> list:
        """Generate raw orders — includes 1 null and 1 duplicate intentionally."""
        orders = [
            {'order_id': 1, 'customer': 'Alice',  'product': 'Laptop', 'amount': 1200, 'status': 'delivered'},
            {'order_id': 2, 'customer': 'Bob',    'product': 'Phone',  'amount': 800,  'status': 'pending'},
            {'order_id': 3, 'customer': None,     'product': 'Tablet', 'amount': 500,  'status': 'delivered'},
            {'order_id': 4, 'customer': 'Diana',  'product': 'Laptop', 'amount': 1200, 'status': 'returned'},
            {'order_id': 5, 'customer': 'Eve',    'product': 'Phone',  'amount': 800,  'status': 'delivered'},
            {'order_id': 6, 'customer': 'Eve',    'product': 'Phone',  'amount': 800,  'status': 'delivered'},
        ]
        log.info(f"Extracted {len(orders)} raw orders")
        return orders   # automatically pushed to XCom as return_value

    @task
    def validate(orders: list) -> dict:
        """Check for nulls and duplicates — return a summary dict."""
        nulls = [o for o in orders if not o.get('customer')]
        seen = set()
        dupes = []
        for o in orders:
            key = (o['customer'], o['product'], o['amount'])
            if key in seen:
                dupes.append(o['order_id'])
            seen.add(key)

        summary = {
            'total': len(orders),
            'nulls': len(nulls),
            'duplicates': len(dupes),
        }
        log.warning(f"Validation: {summary}")
        return summary   # pushed to XCom — downstream tasks can read it

    @task
    def clean(orders: list) -> list:
        """Drop null-customer rows and duplicates."""
        seen = set()
        cleaned = []
        for o in orders:
            if not o.get('customer'):
                log.info(f"Dropping order_id={o['order_id']} — null customer")
                continue
            key = (o['customer'], o['product'], o['amount'])
            if key in seen:
                log.info(f"Dropping order_id={o['order_id']} — duplicate")
                continue
            seen.add(key)
            cleaned.append(o)
        log.info(f"Clean: {len(orders)} in → {len(cleaned)} out")
        return cleaned

    @task
    def transform(orders: list) -> list:
        """Add computed fields to each order."""
        for o in orders:
            o['amount_usd']     = round(o['amount'] * 1.0, 2)
            o['is_completed']   = o['status'] == 'delivered'
            o['customer_upper'] = o['customer'].upper()
            o['category']       = 'Electronics'
            o['high_value']     = o['amount'] >= 1000
        log.info(f"Transform: enriched {len(orders)} records")
        return orders

    @task
    def load(orders: list) -> dict:
        """Simulate loading to Snowflake — return load stats."""
        log.info(f"Loading {len(orders)} records to Snowflake (simulated)...")
        for o in orders:
            log.info(
                f"  INSERT order_id={o['order_id']} "
                f"customer={o['customer_upper']} "
                f"amount={o['amount_usd']} "
                f"high_value={o['high_value']}"
            )
        stats = {
            'loaded': len(orders),
            'delivered': sum(1 for o in orders if o['is_completed']),
            'revenue': sum(o['amount_usd'] for o in orders if o['is_completed']),
            'high_value': sum(1 for o in orders if o['high_value']),
        }
        log.info(f"Load complete: {stats}")
        return stats

    @task
    def report(stats: dict):
        """Print final pipeline report from load stats."""
        summary = (
            f"\n{'='*45}\n"
            f"DAY 3 TASKFLOW PIPELINE REPORT\n"
            f"{'='*45}\n"
            f"Records loaded      : {stats['loaded']}\n"
            f"Delivered orders    : {stats['delivered']}\n"
            f"Revenue (delivered) : ${stats['revenue']:,.2f}\n"
            f"High-value orders   : {stats['high_value']}\n"
            f"{'='*45}"
        )
        log.info(summary)
        print(summary)

    # ── Wire up: return values flow as XCom automatically ────────────────────
    raw       = extract()
    summary   = validate(raw)       # validate gets raw orders
    cleaned   = clean(raw)          # clean also gets raw orders (two consumers)
    enriched  = transform(cleaned)
    stats     = load(enriched)
    report(stats)

    # validate runs in parallel with clean — both read from extract's XCom
    # No >> needed — TaskFlow infers dependencies from function call arguments


taskflow_pipeline()
