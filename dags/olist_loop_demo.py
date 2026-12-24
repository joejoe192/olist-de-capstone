"""
olist_loop_demo.py · Week 11 slide 9, example 3: a loop is not allowed
=======================================================================
A waits for C, C waits for B, B waits for A: no task can ever start.
Airflow refuses this file: it shows up as an import error (red badge on
the Dags page) and the DAG never appears in the list.

Demo: copy into dags/, wait ~30 s, open the red badge, then delete the file.
"""
from airflow.sdk import dag
from airflow.providers.standard.operators.empty import EmptyOperator


@dag(schedule=None, catchup=False, tags=["olist", "demo", "loop"])
def olist_loop_demo():
    a = EmptyOperator(task_id="A")
    b = EmptyOperator(task_id="B")
    c = EmptyOperator(task_id="C")

    a >> b >> c          # the last arrow closes the loop
    #a >> b >> c >> a 

olist_loop_demo()
