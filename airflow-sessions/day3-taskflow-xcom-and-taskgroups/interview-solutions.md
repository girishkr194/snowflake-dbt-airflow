# Day 3 — Interview Solutions: TaskFlow, XCom, and TaskGroups

---

**A1** — XCom (cross-communication) lets tasks share small values with each other. Data is stored in the **Airflow metadata database** (SQLite locally, Postgres in production). It is used for things like row counts, file paths, status flags, and short lists — not large datasets.

---

**A2** —

| | Manual | Return value |
|---|---|---|
| Push | `context['ti'].xcom_push(key='k', value=v)` | `return v` |
| Pull | `context['ti'].xcom_pull(task_ids='t', key='k')` | Function argument (TaskFlow) or `xcom_pull(task_ids='t')` |
| Key used | Whatever key you specify | `return_value` (automatic) |

The return-value shortcut is simpler and is what TaskFlow uses under the hood.

---

**A3** — The TaskFlow API (`@task` decorator) is a modern way to write Airflow tasks as plain Python functions. Two things it does automatically:

1. **XCom push** — the function's return value is automatically pushed to XCom (no `ti.xcom_push` needed)
2. **XCom pull + dependency** — when you pass one task's result as an argument to another task, Airflow automatically sets up the XCom pull AND the dependency (`>>`) between them

---

**A4** — `@dag` is the TaskFlow equivalent of `with DAG(...) as dag:`. It wraps a function that defines the DAG body. Differences:

- `@dag` — the DAG is defined inside a function; you call the function at the bottom to instantiate it
- `with DAG(...) as dag:` — the DAG is defined at module level directly

Both are equivalent in what Airflow produces. `@dag` is preferred when using `@task` for consistency.

---

**A5** — XCom is stored in the metadata DB:
- SQLite (local dev): **~48 KB** limit
- Postgres (production): ~1 GB, but still not for DataFrames

Passing a 500 MB DataFrame via XCom will either exceed the limit or slow the DB to a crawl.

**Fix:** Write the data to a file or object storage (S3, GCS, local disk) in the first task, then pass only the **file path** as XCom. The downstream task reads from the path.

```python
@task
def extract():
    df.to_parquet('/tmp/data/orders.parquet')
    return '/tmp/data/orders.parquet'    # only the path goes via XCom

@task
def transform(path: str):
    df = pd.read_parquet(path)
```

---

**A6** — In a TaskFlow DAG, Airflow infers dependencies from **function call arguments**. When you write:

```python
raw = extract()
cleaned = clean(raw)
```

Airflow sees that `clean` takes `raw` as input — it sets `clean` as downstream of `extract` and wires the XCom pull automatically. You do **not** need `>>` between `@task` functions. You still need `>>` when mixing `@task` with classic operators.

---

**A7** — A TaskGroup is **purely organisational** — it groups tasks into a collapsible box in the UI Graph view. It has zero effect on execution order or how tasks run. Dependencies are still set normally (`>>`) between groups or individual tasks. Think of it as a visual folder.

---

**A8** — Tasks inside a TaskGroup get a prefixed task ID: `group_name.task_id`. To reference them in CLI:

```bash
# Without TaskGroup
airflow tasks test my_dag extract 2024-01-01

# With TaskGroup named 'ingestion_group'
airflow tasks test my_dag ingestion_group.extract 2024-01-01
```

This also shows up in logs, XCom records, and the Grid view labels.

---

**A9** — Passing a 500 MB DataFrame via XCom will fail or corrupt the metadata DB (SQLite limit ~48 KB; even Postgres is not designed for this).

**Fix:** Write to disk or object storage, pass only the path:

```python
@task
def extract():
    df = fetch_data()   # 500 MB DataFrame
    path = '/tmp/orders.parquet'
    df.to_parquet(path)
    return path         # 20-character string — safe for XCom

@task
def transform(path: str):
    df = pd.read_parquet(path)
    # process...
```

---

**A10** — **No, you cannot directly convert a `BranchPythonOperator` to TaskFlow.** `BranchPythonOperator` is a classic operator — it has special Airflow internals that handle the skipping of non-chosen branches. The `@task` decorator does not support this behaviour.

The correct approach is to **mix** TaskFlow and classic operators in the same DAG:

```python
@dag(...)
def my_dag():

    @task
    def prepare():
        return "ready"

    branch = BranchPythonOperator(   # classic operator — no @task
        task_id='branch',
        python_callable=choose_branch,
    )

    prepared = prepare()
    prepared >> branch   # mix: use >> to connect @task output to classic operator
```

---

**A11** — They run **in parallel**. Both `validate(raw)` and `clean(raw)` receive the same XCom value from `extract`. Since neither depends on the other's output, Airflow runs them concurrently. The graph looks like:

```
extract
 ├── validate   (parallel)
 └── clean      (parallel)
      └── transform → load → report
```

---

**A12** — Airflow wires the **exit tasks** of one group to the **entry tasks** of the next group:

- Exit task of `ingestion_group`: `clean` (the last task with no downstream inside the group)
- Entry tasks of `loading_group`: `load_snowflake` and `load_s3` (both have no upstream inside the group)

So the actual wired dependencies are:

```
clean → transform → load_snowflake
                  → load_s3
```

Both `load_snowflake` and `load_s3` wait for `transform` to complete.

---

**A13** — Airflow prefixes task IDs with their TaskGroup name to guarantee uniqueness. If two groups both had a task called `extract`, they would collide without the prefix. The prefix `ingestion_group.extract` makes the task ID globally unique within the DAG. This prefix shows in the UI, logs, CLI, and XCom records.

---

**A14** — Two bugs:

1. **`my_dag` is not called** — the last line is `my_dag` (a reference) instead of `my_dag()` (a call). The DAG never gets instantiated and will not appear in the UI.

2. **`process` does not wait for `get_data`** — actually in this case TaskFlow *does* infer the dependency correctly. The real bug is #1.

**Fix:**
```python
my_dag()   # must call the function to register the DAG
```

---

**A15** — `BashOperator` does not participate in the `@task` XCom system directly, but it can read XComs using **Jinja templating** in the `bash_command` string:

```python
@task
def get_filename():
    return '/tmp/data/orders.csv'

load = BashOperator(
    task_id='load',
    bash_command="wc -l {{ ti.xcom_pull(task_ids='get_filename') }}",
)

filename = get_filename()
filename >> load   # still need >> to set the dependency
```

The `{{ ti.xcom_pull(...) }}` expression is evaluated by Airflow's Jinja template engine when the task runs. This is the standard pattern for passing values from TaskFlow tasks to classic operators.
