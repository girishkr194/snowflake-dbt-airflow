# Day 2 — Writing DAGs, Scheduling, and Operators

## What You Will Learn

1. **DAG file structure** — the anatomy of every DAG file
2. **Task dependencies** — wiring tasks together with `>>`
3. **Scheduling** — when and how often a DAG runs
4. **Operators** — the different types and when to use each
5. **Three real DAGs** — simple pipeline, ETL pipeline, and operators demo

---

## Concept 1 — DAG File Structure

Every DAG file has the same 4 parts:

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# Part 1 — default_args: settings applied to every task
default_args = {
    'owner': 'hariom',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# Part 2 — DAG definition: the pipeline metadata
with DAG(
    dag_id='my_dag',
    default_args=default_args,
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    # Part 3 — Tasks: the actual work
    task_a = PythonOperator(task_id='task_a', python_callable=lambda: print("A"))
    task_b = PythonOperator(task_id='task_b', python_callable=lambda: print("B"))

    # Part 4 — Dependencies: the order tasks run in
    task_a >> task_b
```

---

## Concept 2 — Task Dependencies

The `>>` operator means "runs after". Read it left to right:

```python
# A then B then C — sequential
task_a >> task_b >> task_c

# A triggers B and C in parallel — fan-out
task_a >> [task_b, task_c]

# B and C must both finish before D — fan-in
[task_b, task_c] >> task_d

# Diamond — fan-out then fan-in
task_a >> [task_b, task_c] >> task_d
```

```
# Diamond in the UI Graph view:
      task_a
     /      \
 task_b    task_c
     \      /
      task_d
```

---

## Concept 3 — Scheduling

The `schedule` parameter controls when the DAG runs. Two formats:

### Shorthand

| Schedule | When it runs |
|---|---|
| `'@daily'` | Every day at midnight UTC |
| `'@hourly'` | Every hour |
| `'@weekly'` | Every Sunday midnight |
| `'@monthly'` | First day of each month |
| `'@once'` | Exactly once |
| `None` | Never — only manual trigger |

### Cron expression

```
'0 6 * * *'      →  6:00 AM every day
'0 6 * * 1-5'    →  6:00 AM Monday–Friday only
'0 */4 * * *'    →  Every 4 hours
'30 8 1 * *'     →  8:30 AM on the 1st of every month
```

Cron format: `minute  hour  day-of-month  month  day-of-week`

### Key DAG parameters

| Parameter | What it does |
|---|---|
| `start_date` | Earliest date the DAG can run for |
| `catchup=False` | Do NOT backfill missed runs since `start_date` — only run from now |
| `retries` | How many times to retry a failed task |
| `retry_delay` | How long to wait before retrying |

> **Always set `catchup=False`** unless you explicitly need backfilling. Without it, Airflow creates one run for every missed interval since `start_date`.

---

## Concept 4 — Airflow Operators

An **operator** defines what a task actually does. Each task in a DAG is one operator instance.

| Operator | Import | Use it when |
|---|---|---|
| `PythonOperator` | `airflow.operators.python` | You want to run a Python function |
| `BashOperator` | `airflow.operators.bash` | You want to run a shell command or script |
| `BranchPythonOperator` | `airflow.operators.python` | You need conditional logic — run this path OR that path |
| `EmptyOperator` | `airflow.operators.empty` | You need a placeholder, start/end marker, or join point |
| `FileSensor` | `airflow.sensors.filesystem` | You need to wait for a file to appear before proceeding |

### Sensors vs Operators

- **Operator** — does work immediately when triggered
- **Sensor** — waits (pokes repeatedly) until a condition is true, then passes control downstream

### XCom — passing data between tasks

Tasks are isolated. To pass a small value from one task to another, use **XCom** (cross-communication):

```python
# Push a value
context['ti'].xcom_push(key='my_key', value='hello')

# Pull it in a downstream task
value = context['ti'].xcom_pull(task_ids='push_task', key='my_key')
```

XCom values are stored in the Airflow metadata DB. Use for small values (strings, numbers, short lists) — not large datasets.

### trigger_rule — when does a task run?

By default every task requires **all upstream tasks to succeed**. You can override this:

| Rule | Meaning |
|---|---|
| `all_success` (default) | All upstream tasks succeeded |
| `none_failed_min_one_success` | No upstream failed; at least one succeeded (use after a branch join) |
| `all_done` | All upstream finished — success or failure |
| `one_success` | At least one upstream succeeded |

---

## Concept 5 — DAG 1: `day2_simple_dag`

**File:** `airflow-project/airflow-home/dags/day2_simple_dag.py`

A minimal 4-task pipeline — `extract → transform → load → notify`.

```
extract  →  transform  →  load  →  notify (BashOperator)
```

- Runs `@daily`
- Uses only `PythonOperator` and `BashOperator`
- Good starting point to understand structure and scheduling

**To run:**
```bash
airflow dags unpause day2_simple_dag
airflow dags trigger day2_simple_dag
```

---

## Concept 6 — DAG 2: `day2_pipeline_dag`

**File:** `airflow-project/airflow-home/dags/day2_pipeline_dag.py`

A realistic 8-task ETL pipeline with actual file I/O. Reads/writes JSON files in `/tmp/airflow_pipeline/`.

### Pipeline flow

```
extract → validate → clean → transform → enrich → load → verify_load → generate_report
```

### What each task does

| Task | Operator | What it does |
|---|---|---|
| `extract` | PythonOperator | Writes 6 sample orders (with 1 null + 1 duplicate) to `raw_orders.json` |
| `validate` | PythonOperator | Reads raw file, counts and logs invalid rows |
| `clean` | PythonOperator | Drops nulls and duplicates → writes `clean_orders.json` |
| `transform` | PythonOperator | Adds `amount_usd`, `is_completed`, `customer_upper` fields |
| `enrich` | PythonOperator | Adds `category` and `high_value` flag from lookup → writes `enriched_orders.json` |
| `load` | PythonOperator | Logs each row as a simulated Snowflake INSERT |
| `verify_load` | BashOperator | Shell: confirms enriched file exists and is non-empty |
| `generate_report` | PythonOperator | Writes pipeline summary report and prints it to task logs |

### Reading the report

The report is printed to the Airflow task log — no terminal needed:

1. Go to `http://localhost:8080`
2. Click `day2_pipeline_dag` → Grid tab
3. Click `generate_report` task → **Log**

Report output looks like:
```
=============================================
PIPELINE REPORT — 2024-01-01 00:00:00 UTC
=============================================
Total orders loaded : 4
Delivered orders    : 3
Revenue (delivered) : $2,800.00
High-value orders   : 2
=============================================
```

The file is also written to `/tmp/airflow_pipeline/pipeline_report.txt` in WSL:
```bash
cat /tmp/airflow_pipeline/pipeline_report.txt
```

**To run:**
```bash
airflow dags unpause day2_pipeline_dag
airflow dags trigger day2_pipeline_dag
```

---

## Concept 7 — DAG 3: `day2_operators_demo`

**File:** `airflow-project/airflow-home/dags/day2_operators_demo.py`

A single DAG that demonstrates 6 different operators so you can explain each one clearly.

### Pipeline flow

```
start (Empty)
 ├── python_task (Python)
 └── bash_task (Bash) → create_trigger_file → file_sensor (Sensor) → branch_task (Branch)
                                                                           ├── morning_task ──┐
                                                                           └── afternoon_task ┘
                                                                                    join (Empty, trigger_rule)
                                                                                      └── xcom_push → xcom_pull → end (Empty)
```

### What each task demonstrates

| Task | Operator | What it teaches |
|---|---|---|
| `start` | `EmptyOperator` | Used as a start marker — does nothing, purely structural |
| `python_task` | `PythonOperator` | Runs any Python function — most common operator |
| `bash_task` | `BashOperator` | Runs shell commands — prints system info, creates a folder |
| `create_trigger_file` | `PythonOperator` | Creates a file so the sensor can find it |
| `file_sensor` | `FileSensor` | Pokes every 10s until `/tmp/operators_demo/trigger.txt` appears |
| `branch_task` | `BranchPythonOperator` | Checks current hour — routes to `morning_task` or `afternoon_task` |
| `morning_task` / `afternoon_task` | `PythonOperator` | Only one runs — the other is skipped |
| `join` | `EmptyOperator` | Merge point after branch — uses `none_failed_min_one_success` rule |
| `xcom_push_task` | `PythonOperator` | Pushes a string value into XCom |
| `xcom_pull_task` | `PythonOperator` | Pulls and logs the value from XCom |
| `end` | `EmptyOperator` | End marker — purely structural |

### Key things to show in the UI

- **Graph tab** — shows the full branching structure visually
- **Skipped tasks** — the branch not taken shows in pink/grey
- **`join` trigger_rule** — without `none_failed_min_one_success`, join would fail because one branch was skipped
- **XCom tab** — go to Admin → XComs to see the value `xcom_push_task` stored

**To run:**
```bash
airflow dags unpause day2_operators_demo
airflow dags trigger day2_operators_demo
```

---

## Concept 8 — Running DAGs

### Step 1 — Place the DAG file

The Scheduler reads from `airflow-project/airflow-home/dags/`. All three DAG files are already there.

> **The DAG does not appear instantly.** The Scheduler polls every ~30 seconds. After saving a new file, wait 30–60 seconds then refresh `http://localhost:8080`.

### Step 2 — Test a single task (no DB record)

```bash
airflow tasks test day2_simple_dag extract 2024-01-01
airflow tasks test day2_pipeline_dag clean 2024-01-01
airflow tasks test day2_operators_demo python_task 2024-01-01
```

You see the task output immediately in the terminal. This run does not appear in the UI.

### Step 3 — Trigger the full DAG

```bash
airflow dags unpause <dag_id>
airflow dags trigger <dag_id>
```

### Step 4 — Watch in the UI

`http://localhost:8080` → click the DAG → **Grid** tab → green = success, red = failed, pink = skipped.

Click any task square → **Log** to read that task's output.

---

## File Structure

```
airflow-project/
├── airflow-env/                      ← Python virtualenv (not in git)
├── airflow-home/                     ← AIRFLOW_HOME
│   ├── airflow.cfg                   ← dags_folder points to airflow-home/dags/
│   ├── airflow.db
│   ├── logs/
│   └── dags/                         ← Scheduler reads from here
│       ├── day2_simple_dag.py        ✓ simple 4-task pipeline
│       ├── day2_pipeline_dag.py      ✓ 8-task ETL with real file I/O
│       └── day2_operators_demo.py    ✓ 6 operators in one DAG
└── dags/                             ← Source files edited in VS Code
    ├── day2_simple_dag.py
    ├── day2_pipeline_dag.py
    └── day2_operators_demo.py
```

---

## Summary

| Concept | Key takeaway |
|---|---|
| DAG file structure | 4 parts: imports → default_args → DAG definition → tasks + dependencies |
| `>>` operator | `A >> B` means B runs after A succeeds |
| `[B, C]` in dependencies | Fan-out (A triggers both) or fan-in (both must finish before D) |
| `schedule='@daily'` | Runs once per day at midnight UTC |
| Cron syntax | `'0 6 * * *'` = 6 AM daily, `'0 6 * * 1-5'` = 6 AM weekdays only |
| `catchup=False` | Never backfill — only run from now forward |
| `PythonOperator` | Runs any Python function — most common operator |
| `BashOperator` | Runs shell commands, scripts, CLI tools |
| `BranchPythonOperator` | Conditional routing — only one path runs, rest are skipped |
| `EmptyOperator` | Placeholder / start / end / join point — no logic |
| `FileSensor` | Waits (pokes) until a file exists — sensors wait for external events |
| XCom | Pass small values between tasks via the metadata DB |
| `trigger_rule` | Controls when a task runs relative to upstream — default is `all_success` |
| `airflow tasks test` | Run one task immediately from CLI, no DB record — use during development |
| `airflow dags trigger` | Manually trigger a full DAG run |
