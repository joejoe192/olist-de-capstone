from datetime import datetime
from airflow.sdk import dag, task
 
@dag(
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
)
def hello_pipeline():
    @task
    def extract():
        return [1, 2, 3]
    @task
    def transform(rows):
        return [r * 10 for r in rows]
    @task
    def load(rows):
        print(f"Loaded {rows}")
 
    load(transform(extract()))
 
hello_pipeline()
