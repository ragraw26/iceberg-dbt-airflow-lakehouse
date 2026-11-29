"""Daily lakehouse pipeline: ingest -> transform & test -> publish -> maintain.

Write-audit-publish:
  1. ingest  writes the day's batch into raw Iceberg tables (idempotent per day)
  2. dbt     builds and tests every model; any failed test stops the run here
  3. publish copies the tested marts into the Iceberg analytics namespace
  4. maintain expires old Iceberg snapshots (Sundays only)

dbt and the pipeline code run in their own virtualenv (LAKEHOUSE_PYTHON /
LAKEHOUSE_DBT) so their dependencies never clash with Airflow's.
"""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

LAKEHOUSE_HOME = os.environ.get("LAKEHOUSE_HOME", str(Path(__file__).resolve().parents[2]))
PYTHON = os.environ.get("LAKEHOUSE_PYTHON", "python")
DBT = os.environ.get("LAKEHOUSE_DBT", "dbt")
DBT_ARGS = "--project-dir dbt --profiles-dir dbt"
CLI = f"cd {LAKEHOUSE_HOME} && {PYTHON} -m lakehouse.cli"
# cautious: a test that also depends on a later layer waits for that layer
DBT_BUILD = f"cd {LAKEHOUSE_HOME} && {DBT} build {DBT_ARGS} --indirect-selection cautious"

ENV = {"LAKEHOUSE_HOME": LAKEHOUSE_HOME, "PATH": os.environ.get("PATH", "")}

default_args = {
    "owner": "analytics-engineering",
    "retries": int(os.environ.get("LAKEHOUSE_TASK_RETRIES", "2")),
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}


@dag(
    dag_id="lakehouse_daily",
    description="Iceberg + dbt lakehouse: ingest, build, test, publish, maintain",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    dagrun_timeout=timedelta(hours=2),
    tags=["iceberg", "dbt", "lakehouse"],
    doc_md=__doc__,
)
def lakehouse_daily():
    ingest = BashOperator(
        task_id="ingest_raw",
        bash_command=CLI + " ingest --start {{ ds }} --run-id {{ run_id }}",
        env=ENV,
        append_env=True,
        doc_md="Land the day's batch in raw Iceberg tables. Re-running replaces the same partition.",
    )

    dbt_staging = BashOperator(
        task_id="dbt_build_staging",
        bash_command=DBT_BUILD + " --select resource_type:seed source:raw staging",
        env=ENV,
        append_env=True,
        doc_md="Seeds and staging models plus their tests. Source data problems fail here, early.",
    )

    dbt_marts = BashOperator(
        task_id="dbt_build_marts",
        bash_command=DBT_BUILD + " --select intermediate marts",
        env=ENV,
        append_env=True,
        doc_md="Intermediate and mart models, unit tests and the MRR reconciliation test.",
    )

    publish = BashOperator(
        task_id="publish_marts",
        bash_command=CLI + " publish --run-id {{ run_id }}",
        env=ENV,
        append_env=True,
        doc_md="Only runs after every dbt test passed. Publishes marts to the Iceberg analytics namespace.",
    )

    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def is_maintenance_day(logical_date=None) -> bool:
        return logical_date.weekday() == 6  # Sunday

    maintain = BashOperator(
        task_id="expire_snapshots",
        bash_command=CLI + " maintain --retain-days 7",
        env=ENV,
        append_env=True,
    )

    ingest >> dbt_staging >> dbt_marts >> publish >> is_maintenance_day() >> maintain


lakehouse_daily()
