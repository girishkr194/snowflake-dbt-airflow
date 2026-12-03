# Day 3 — TaskFlow API, XCom, and TaskGroups

## What You Will Learn

1. **XCom deep dive** — how tasks share data, limits, when to use it
2. **TaskFlow API** — writing DAGs with `@task` decorator (modern style)
3. **TaskGroup** — visually grouping tasks in the UI
4. **Two real DAGs** — TaskFlow ETL pipeline and TaskGroup demo

---

## Concept 1 — XCom Deep Dive

### What is XCom?

XCom (cross-communication) lets tasks pass small values to each other via Airflow's metadata database.

```
task_a  ──pushes value──▶  metadata DB  ──pulls value──▶  task_b
```

### Manual XCom (classic style)

```python
# Push — in task A
def push(**context):
    context['ti'].xcom_push(key='order_count', value=42)

# Pull — in task B
def pull(**context):
    count = context['ti'].xcom_pull(task_ids='push_task', key='order_count')
    print(f"Got {count} orders")

push_task = PythonOperator(task_id='push_task', python_callable=push, provide_context=True)
pull_task = PythonOperator(task_id='pull_task', python_callable=pull, provide_context=True)
```

### Return-value XCom (shortcut)

If a PythonOperator function **returns a value**, Airflow automatically pushes it as XCom with key `return_value`:

```python
def get_count():
    return 42   # automatically pushed to XCom

def use_count(**context):
    count = context['ti'].xcom_pull(task_ids='count_task')  # no key needed
    print(f"Got {count}")
```

### XCom rules

| Rule | Detail |
|---|---|
| Stored in | Airflow metadata DB (SQLite locally, Postgres in prod) |
| Max size | ~48 KB for SQLite, ~1 GB for Postgres — but keep it small |
| Use for | Row counts, file paths, status strings, short lists |
| Do NOT use for | DataFrames, large JSON, binary files — write to disk or S3 instead |
| Visible in UI | Admin → XComs — shows every key/value stored |

### Where to view XComs in the UI

`http://localhost:8080` → **Admin** → **XComs** → shows dag_id, task_id, key, value, timestamp

---

## Concept 2 — TaskFlow API (`@task` decorator)

### The old way (verbose)

```python
def extract():
    return {'rows': 100}

def transform(ti):
    data = ti.xcom_pull(task_ids='extract')
    return {'rows': data['rows'], 'clean': True}

t1 = PythonOperator(task_id='extract', python_callable=extract)
t2 = PythonOperator(task_id='transform', python_callable=transform, provide_context=True)
t1 >> t2
```

### The new way — TaskFlow API

```python
from airflow.decorators import dag, task

@dag(schedule='@daily', start_date=datetime(2024, 1, 1), catchup=False)
def my_pipeline():

    @task
    def extract():
        return {'rows': 100}   # return value auto-pushed to XCom

    @task
    def transform(data):       # receives XCom from extract automatically
        data['clean'] = True
        return data

    @task
    def load(data):
        print(f"Loading {data['rows']} rows")

    # Dependencies are inferred from function call order
    raw = extract()
    cleaned = transform(raw)
    load(cleaned)

my_pipeline()   # instantiate the DAG
```

### What TaskFlow gives you

| Feature | Classic style | TaskFlow (`@task`) |
|---|---|---|
| XCom push | `ti.xcom_push(...)` | Just `return value` |
| XCom pull | `ti.xcom_pull(...)` | Function argument — automatic |
| Dependencies | `t1 >> t2` | Inferred from function call |
| Code length | Long | Much shorter |
| Readability | Harder | Reads like normal Python |

### When to use TaskFlow vs classic

- **Use TaskFlow** — when tasks are pure Python functions passing data to each other
- **Use classic** — when using non-Python operators (`BashOperator`, `FileSensor`, `BranchPythonOperator`) — these don't support `@task`
- **Mix both** — you can use `@task` functions and classic operators in the same DAG

---

## Concept 3 — TaskGroup

### What is a TaskGroup?

A **TaskGroup** visually groups related tasks into a collapsible box in the UI Graph view. It has no effect on execution — purely organisational.

```
Without TaskGroup:          With TaskGroup:
extract                     [▶ ingestion  ] ← collapsed view in UI
validate                    transform
clean                       [▶ loading    ]
transform
load_snowflake
load_s3
verify
```

### How to define a TaskGroup

```python
from airflow.utils.task_group import TaskGroup

with DAG(...) as dag:

    with TaskGroup('ingestion') as ingestion_group:
        extract = PythonOperator(task_id='extract', ...)
        validate = PythonOperator(task_id='validate', ...)
        clean = PythonOperator(task_id='clean', ...)

    transform = PythonOperator(task_id='transform', ...)

    with TaskGroup('loading') as loading_group:
        load_sf = PythonOperator(task_id='load_snowflake', ...)
        load_s3 = PythonOperator(task_id='load_s3', ...)
        verify = PythonOperator(task_id='verify', ...)

    ingestion_group >> transform >> loading_group
```

### TaskGroup in TaskFlow API

```python
from airflow.decorators import task_group

@task_group
def ingestion():
    raw = extract()
    validated = validate(raw)
    return clean(validated)
```

### Key points

- Task IDs inside a group become `group_name.task_id` (e.g., `ingestion.extract`)
- Groups can be nested inside other groups
- In the UI: click the group box to expand/collapse it
- Dependencies go between groups, not individual tasks

---

## Concept 4 — DAG 1: `day3_taskflow_pipeline`

**File:** `airflow-project/airflow-home/dags/day3_taskflow_pipeline.py`

A full ETL pipeline written entirely with the TaskFlow API — no classic operators.

### Pipeline flow

```
extract() → validate() → clean() → transform() → load() → report()
```

Each function's return value flows automatically to the next via XCom.

### What each task does

| Task | What it does | XCom pushed |
|---|---|---|
| `extract` | Generates 6 sample orders (with 1 null + 1 duplicate) | List of raw orders |
| `validate` | Counts nulls and duplicates, returns stats dict | Validation summary |
| `clean` | Drops nulls and duplicates | List of clean orders |
| `transform` | Adds `amount_usd`, `is_completed`, `customer_upper` | Enriched list |
| `load` | Logs simulated Snowflake INSERTs | Load summary dict |
| `report` | Prints pipeline summary from load stats | None |

### Seeing XCom values in the UI

After a run:
1. Click any task in Grid view → **XCom** tab — shows what that task returned
2. Admin → XComs — shows all values for the run

### How to run

```bash
airflow dags unpause day3_taskflow_pipeline
airflow dags trigger day3_taskflow_pipeline
```

---

## Concept 5 — DAG 2: `day3_taskgroup_demo`

**File:** `airflow-project/airflow-home/dags/day3_taskgroup_demo.py`

Same ETL pipeline as above but reorganised into **three TaskGroups** to show the UI grouping feature.

### Pipeline flow with groups

```
[▶ ingestion_group]  →  transform  →  [▶ loading_group]
   ├── extract                            ├── load_snowflake
   ├── validate                           ├── load_s3
   └── clean                             └── verify
```

### What to show in the UI

- **Graph tab** — three coloured boxes, each collapsible
- Click `ingestion_group` box → expands to show `extract`, `validate`, `clean`
- Task IDs in logs: `ingestion_group.extract`, `loading_group.load_snowflake`
- Dependencies set at group level: `ingestion_group >> transform >> loading_group`

### How to run

```bash
airflow dags unpause day3_taskgroup_demo
airflow dags trigger day3_taskgroup_demo
```

---

## Concept 6 — Running Day 3 DAGs

### Test a single task

```bash
# TaskFlow DAG
airflow tasks test day3_taskflow_pipeline extract 2024-01-01

# TaskGroup DAG (note the dot notation for grouped tasks)
airflow tasks test day3_taskgroup_demo ingestion_group.extract 2024-01-01
```

### Check XComs after a run

```bash
# CLI
airflow tasks states-for-dag-run day3_taskflow_pipeline <run_id>

# Or in UI: Admin → XComs → filter by dag_id
```

---

## File Structure

```
airflow-sessions/
├── day1-introduction-and-setup/
├── day2-dag-dependencies-and-task-flow/
└── day3-taskflow-xcom-and-taskgroups/
    ├── notes.md                  ← this file
    ├── interview-questions.md
    ├── interview-solutions.md
    └── practice-exercises.md

airflow-project/airflow-home/dags/
├── day2_simple_dag.py
├── day2_pipeline_dag.py
├── day2_operators_demo.py
├── day3_taskflow_pipeline.py     ← TaskFlow API DAG
└── day3_taskgroup_demo.py        ← TaskGroup DAG
```

---

## Summary

| Concept | Key takeaway |
|---|---|
| XCom | Store/retrieve small values between tasks via metadata DB — keep under 48 KB |
| `return value` | PythonOperator auto-pushes the return value as XCom `return_value` key |
| `@task` decorator | TaskFlow API — return value = XCom push, function arg = XCom pull, calls = dependencies |
| `@dag` decorator | TaskFlow way to define a DAG — replaces `with DAG(...) as dag:` |
| TaskFlow vs classic | Use `@task` for Python functions; use classic for Bash/Sensor/Branch operators |
| Mix both | `@task` functions and classic operators work together in the same DAG |
| `TaskGroup` | Visual grouping in UI — no execution change, purely organisational |
| Group task ID | `group_name.task_id` — e.g., `ingestion_group.extract` |
| Nested groups | TaskGroups can be nested inside other TaskGroups |
| `trigger_rule` | Use `none_failed_min_one_success` at join points after branches |
