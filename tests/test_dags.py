"""
tests/test_dags.py · DAG integrity tests
=====================================================================
Catches the errors of Week 11 before the Airflow UI does: import errors,
schedule="None", two files with the same dag_id, tasks in the wrong order.

Needs Airflow installed, so run it inside the Airflow container:
    docker compose exec airflow-scheduler pytest /opt/airflow/project/tests/test_dags.py \
        -c /opt/airflow/project/pytest.ini --rootdir /opt/airflow/project
Without Airflow (on your own machine) these tests are skipped.
"""
import ast
from collections import Counter
from pathlib import Path

import pytest

pytest.importorskip("airflow")
from airflow.models import DagBag  # noqa: E402

DAGS_DIR = Path(__file__).resolve().parent.parent / "dags"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, dagbag.import_errors


def test_dag_ids_are_unique():
    """Two files with dag_id="olist_etl": Airflow keeps overwriting one with the other."""
    ids = []
    for f in DAGS_DIR.glob("*.py"):
        for node in ast.walk(ast.parse(f.read_text(encoding="utf-8"))):
            if isinstance(node, ast.keyword) and node.arg == "dag_id" \
                    and isinstance(node.value, ast.Constant):
                ids.append(node.value.value)
    twice = [i for i, n in Counter(ids).items() if n > 1]
    assert twice == [], f"dag_id used in more than one file: {twice}"


def test_olist_etl_tasks_in_order(dagbag):
    dag = dagbag.dags.get("olist_etl")
    assert dag is not None
    order = [t.task_id for t in dag.topological_sort()]
    assert order == ["gate1_raw", "gate2_staging", "gate3_dw"]


def test_olist_etl_settings(dagbag):
    dag = dagbag.dags.get("olist_etl")
    assert dag.max_active_runs == 1                     # one watermark: never two runs at once
    assert dag.catchup is False


def test_olist_etl_tasks_share_run_id(dagbag):
    dag = dagbag.dags.get("olist_etl")
    for task in dag.tasks:
        assert "{{ run_id }}" in task.bash_command, task.task_id
