from airflow.sdk import dag
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

@dag(schedule=None, tags=["olist", "test"])
def test_olist_connection():
    SQLExecuteQueryOperator(
        task_id="check_db",
        conn_id="olist_dw",
        sql="SELECT current_database(), now();",
        show_return_value_in_logs=True,
    )

test_olist_connection()