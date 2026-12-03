# Day 3 — Practice Exercises: TaskFlow, XCom, and TaskGroups

> All DAG files are in `airflow-project/airflow-home/dags/`.
> Estimated total time: 60–90 minutes.

---

## Pre-Check

```bash
source /mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-env/bin/activate
export AIRFLOW_HOME=/mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-home
airflow dags list
```

Confirm `day3_taskflow_pipeline` and `day3_taskgroup_demo` appear in the list.

---

## Exercise 1 — Run the TaskFlow Pipeline and Inspect XComs

### Step 1: Trigger the DAG

```bash
airflow dags unpause day3_taskflow_pipeline
airflow dags trigger day3_taskflow_pipeline
```

### Step 2: Watch in the UI

Open `http://localhost:8080` → click `day3_taskflow_pipeline` → Grid tab → all tasks should go green.

### Step 3: Inspect XCom values

Go to **Admin → XComs** in the top menu. Filter by `dag_id = day3_taskflow_pipeline`.

You will see one XCom row per task — each showing:
- `task_id` — which task pushed the value
- `key` — always `return_value` for `@task` functions
- `value` — the actual data returned (list, dict, etc.)

**Checkpoint:** You can see the list of orders from `extract`, the stats dict from `validate`, and the load summary from `load` — all stored in XCom.

### Step 4: Check a specific task's XCom via CLI

```bash
# Not directly supported via CLI — use the UI or Python
# But you can see all XComs for a run:
airflow dags list-runs --dag-id day3_taskflow_pipeline
```

---

## Exercise 2 — Inspect the Graph View of Both DAGs

### TaskFlow DAG

Go to `http://localhost:8080` → `day3_taskflow_pipeline` → **Graph** tab.

Observe:
- `validate` and `clean` both branch from `extract` — they run in **parallel**
- `transform` only starts after `clean` completes
- Dependencies are drawn automatically — no `>>` was written between these tasks

### TaskGroup DAG

Go to `day3_taskgroup_demo` → **Graph** tab.

Observe:
- Two coloured boxes: `ingestion_group` and `loading_group`
- Click each box to expand/collapse it
- Inside `loading_group`: `load_snowflake` and `load_s3` are side by side (parallel), then `verify` follows both

**Checkpoint:** You can explain the difference between the two graph layouts.

---

## Exercise 3 — Add a New `@task` to the TaskFlow Pipeline

Open `day3_taskflow_pipeline.py` in VS Code.

### Step 1: Add a `quality_check` task between `validate` and `clean`

```python
@task
def quality_check(summary: dict) -> bool:
    if summary['nulls'] > 0 or summary['duplicates'] > 0:
        log.warning(f"Quality issues found: {summary}")
    passed = summary['total'] > 0
    log.info(f"Quality check passed: {passed}")
    return passed
```

### Step 2: Wire it into the pipeline

```python
raw      = extract()
summary  = validate(raw)
ok       = quality_check(summary)   # new task
cleaned  = clean(raw)
```

Note: `quality_check` and `clean` can run in parallel since neither depends on the other.

### Step 3: Trigger and verify

```bash
airflow dags trigger day3_taskflow_pipeline
```

In the Graph tab — confirm `quality_check` appears between `validate` and nothing (it doesn't block `clean`).

Check Admin → XComs — `quality_check` should show `return_value = True`.

**Checkpoint:** New task appears in the graph. XCom shows `True`.

---

## Exercise 4 — Add a TaskGroup to an Existing DAG

Open `day3_taskgroup_demo.py`.

### Step 1: Add a new `reporting_group` after `loading_group`

```python
def summary_report():
    with open(ENRICHED_FILE) as f:
        orders = json.load(f)
    delivered = sum(1 for o in orders if o['is_completed'])
    log.info(f"Summary: {len(orders)} orders, {delivered} delivered")

def cleanup():
    import shutil
    if os.path.exists(BASE_DIR):
        shutil.rmtree(BASE_DIR)
        log.info(f"Cleaned up {BASE_DIR}")
```

```python
with TaskGroup('reporting_group') as reporting_group:
    t_report  = PythonOperator(task_id='summary_report', python_callable=summary_report)
    t_cleanup = PythonOperator(task_id='cleanup',        python_callable=cleanup)
    t_report >> t_cleanup
```

### Step 2: Connect it

```python
ingestion_group >> t_transform >> loading_group >> reporting_group
```

### Step 3: Trigger and check

In the Graph tab — confirm three groups now appear: `ingestion_group`, `loading_group`, `reporting_group`.

**Checkpoint:** Three groups visible. All tasks green. `cleanup` deletes `/tmp/airflow_taskgroup/`.

---

## Exercise 5 — Pass XCom from `@task` to a BashOperator

### Step 1: Add a `@task` function that returns a file path

In `day3_taskflow_pipeline.py`, add:

```python
@task
def get_report_path() -> str:
    path = '/tmp/airflow_pipeline/report.txt'
    with open(path, 'w') as f:
        f.write("pipeline complete\n")
    return path
```

### Step 2: Add a BashOperator that reads that path via Jinja

```python
from airflow.operators.bash import BashOperator

check_report = BashOperator(
    task_id='check_report',
    bash_command="cat {{ ti.xcom_pull(task_ids='get_report_path') }}",
)
```

### Step 3: Wire it

```python
path = get_report_path()
path >> check_report   # classic >> needed to connect @task to classic operator
```

### Step 4: Trigger and check logs

In the UI → `check_report` → Log — confirm you see `"pipeline complete"` printed by the BashOperator.

**Checkpoint:** BashOperator reads the file path from XCom via Jinja template. Output visible in logs.

---

## Exercise 6 — CLI Exploration

```bash
# List all tasks in the TaskGroup DAG (note the dot-prefixed group tasks)
airflow tasks list day3_taskgroup_demo

# Test a single task inside a group (note the dot notation)
airflow tasks test day3_taskgroup_demo ingestion_group.extract 2024-01-01
airflow tasks test day3_taskgroup_demo ingestion_group.clean 2024-01-01

# Test a TaskFlow task
airflow tasks test day3_taskflow_pipeline extract 2024-01-01
airflow tasks test day3_taskflow_pipeline validate 2024-01-01

# See run history
airflow dags list-runs --dag-id day3_taskflow_pipeline
airflow dags list-runs --dag-id day3_taskgroup_demo
```

**Checkpoint:** You can see `ingestion_group.extract` etc. in the task list. Each `tasks test` command prints output immediately.

---

## Stretch Goals

1. **Nest TaskGroups** — inside `ingestion_group`, create a sub-group called `raw_checks` containing `validate` and a new `schema_check` task. Observe the nested box in the Graph view.

2. **XCom with multiple consumers** — in `day3_taskflow_pipeline`, add a third consumer of `extract()`'s output (e.g., a `count_records` task). Confirm all three consumers run in parallel by watching the Grid view.

3. **Custom XCom key** — rewrite the `load` task to use `ti.xcom_push(key='load_stats', value=stats)` instead of `return stats`. Update `report` to pull with `ti.xcom_pull(task_ids='load', key='load_stats')`. Compare the XCom entries in Admin → XComs — the key will show `load_stats` instead of `return_value`.

4. **Mix TaskFlow and BranchPythonOperator** — add a branch after `validate` that skips `clean` if no nulls or duplicates were found. Use a classic `BranchPythonOperator` and wire it with `>>` from the TaskFlow result.
