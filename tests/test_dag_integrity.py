"""DAG integrity checks. Run in the Airflow environment: pytest tests/test_dag_integrity.py"""

from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")
from airflow.models.dagbag import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS), include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_write_audit_publish_order(dagbag):
    dag = dagbag.dags["lakehouse_daily"]
    order = ["ingest_raw", "dbt_build_staging", "dbt_build_marts", "publish_marts"]
    for upstream, downstream in zip(order, order[1:], strict=False):
        assert downstream in dag.get_task(upstream).downstream_task_ids


def test_runs_one_at_a_time_with_retries(dagbag):
    dag = dagbag.dags["lakehouse_daily"]
    assert dag.max_active_runs == 1
    assert all(t.retries >= 1 for t in dag.tasks)
