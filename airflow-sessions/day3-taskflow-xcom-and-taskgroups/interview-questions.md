# Day 3 — Interview Questions: TaskFlow, XCom, and TaskGroups

> 15 questions. Difficulty: (Warm-up) → (Conceptual) → (Scenario) → (Tricky)

---

**Q1 (Warm-up)** — What is XCom in Airflow? Where is the data stored and what is it used for?

**Q2 (Warm-up)** — What is the difference between `xcom_push` / `xcom_pull` manually versus returning a value from a PythonOperator function?

**Q3 (Warm-up)** — What is the TaskFlow API? Name two things `@task` does automatically that you have to do manually in classic style.

**Q4 (Warm-up)** — What does a `@dag` decorator do? How does it differ from `with DAG(...) as dag:`?

**Q5 (Conceptual)** — What is the size limit of XCom and why does it matter? What should you do instead when you need to pass a large dataset between tasks?

**Q6 (Conceptual)** — In a TaskFlow DAG, how does Airflow infer task dependencies? Do you still need `>>`?

**Q7 (Conceptual)** — What is a TaskGroup? Does it affect execution order or is it purely cosmetic?

**Q8 (Conceptual)** — How do you reference a task inside a TaskGroup in CLI commands? Give an example.

**Q9 (Scenario)** — You write a TaskFlow DAG where `extract()` returns a 500 MB DataFrame. What problem will you hit and how do you fix it?

**Q10 (Scenario)** — You have a classic DAG with a `BranchPythonOperator`. Can you convert it to TaskFlow? Why or why not?

**Q11 (Scenario)** — In `day3_taskflow_pipeline`, both `validate()` and `clean()` receive `raw` as an argument. What does Airflow create in the dependency graph — do they run in sequence or in parallel?

**Q12 (Scenario)** — In `day3_taskgroup_demo`, the dependency is `ingestion_group >> t_transform >> loading_group`. Inside `ingestion_group` the last task is `clean`. Inside `loading_group` the first tasks are `load_snowflake` and `load_s3`. What exact dependency does Airflow wire between the groups?

**Q13 (Scenario)** — You trigger `day3_taskgroup_demo` and it runs fine. In the UI you see tasks named `ingestion_group.extract`, `ingestion_group.validate`, `ingestion_group.clean`. Why do they have that prefix and not just `extract`, `validate`, `clean`?

**Q14 (Tricky)** — What is wrong with this TaskFlow DAG?

```python
@dag(schedule='@daily', start_date=datetime(2024, 1, 1), catchup=False)
def my_dag():

    @task
    def get_data():
        return [1, 2, 3]

    @task
    def process(items):
        for item in items:
            print(item)

    process(get_data())

my_dag
```

**Q15 (Tricky)** — You want to pass data from a `@task` function to a `BashOperator`. XCom works between PythonOperators but `BashOperator` does not use the `@task` system. How do you pass a value from a TaskFlow task to a BashOperator?
