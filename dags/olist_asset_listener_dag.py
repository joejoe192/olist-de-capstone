"""
olist_asset_listener_dag.py · try the asset: runs by itself after every successful gate3_dw
"""
from datetime import datetime

from airflow import DAG
from airflow.sdk import Asset

try:
    from airflow.providers.standard.operators.bash import BashOperator   # Airflow 3
except ImportError:
    from airflow.operators.bash import BashOperator                      # Airflow 2

# same name + uri as in olist_etl_dag.py = the same asset
FACT_ORDER_ITEMS = Asset(name="olist_fact_order_items", uri="file://olist/dw/fact_order_items")

with DAG(
    dag_id="olist_asset_listener",
    start_date=datetime(2026, 1, 1),
    schedule=[FACT_ORDER_ITEMS],             # no cron: waits for the asset
    catchup=False,
    tags=["capstone", "olist", "asset"],
) as dag:

    BashOperator(
        task_id="say_fact_updated",
        bash_command="echo 'fact_order_items was updated by run: {{ triggering_asset_events }}'",
    )
