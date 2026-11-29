# Everything runs locally: no Docker, no cloud account.
SHELL := /bin/bash
export LAKEHOUSE_HOME := $(CURDIR)
VENV    := .venv
AF_VENV := .venv-airflow
PY      := $(VENV)/bin/python
DBT     := $(VENV)/bin/dbt --no-use-colors
DBT_ARGS := --project-dir dbt --profiles-dir dbt

START ?= 2025-01-01
END   ?= 2025-05-31
DAY   ?= 2025-06-01

.PHONY: setup demo backfill build publish incremental history test lint airflow-setup airflow-test clean

setup:                ## create the pipeline/dbt virtualenv
	python3 -m venv $(VENV) && $(VENV)/bin/pip install -q -r requirements-dev.txt

demo: backfill build publish incremental history   ## full walkthrough, about 2 minutes

backfill:             ## land Jan-May as daily Iceberg batches (idempotent)
	mkdir -p build && $(PY) -m lakehouse.cli ingest --start $(START) --end $(END) --run-id backfill

build:                ## dbt build: models + data tests + unit tests
	$(DBT) build $(DBT_ARGS)

publish:              ## publish tested marts to the Iceberg analytics namespace
	$(PY) -m lakehouse.cli publish --run-id manual

incremental:          ## one more day with late events; fct_viewing_daily rebuilds only touched dates
	$(PY) -m lakehouse.cli ingest --start $(DAY) --run-id incremental
	$(DBT) build $(DBT_ARGS)
	$(PY) -m lakehouse.cli publish --run-id incremental

history:              ## Iceberg snapshot history for a published mart
	$(PY) -m lakehouse.cli history analytics.fct_viewing_daily

test:                 ## python tests
	$(PY) -m pytest -q tests/test_pipeline.py

lint:
	$(VENV)/bin/ruff check lakehouse tests airflow && $(VENV)/bin/ruff format --check lakehouse tests airflow

airflow-setup:        ## separate Airflow virtualenv
	python3 -m venv $(AF_VENV) && $(AF_VENV)/bin/pip install -q -r requirements-airflow.txt

airflow-test:         ## run the whole DAG once for $(DAY), end to end
	export AIRFLOW_HOME=$(CURDIR)/.airflow AIRFLOW__CORE__DAGS_FOLDER=$(CURDIR)/airflow/dags \
	       AIRFLOW__CORE__LOAD_EXAMPLES=False LAKEHOUSE_TASK_RETRIES=0 \
	       LAKEHOUSE_PYTHON=$(CURDIR)/$(PY) LAKEHOUSE_DBT=$(CURDIR)/$(VENV)/bin/dbt; \
	$(AF_VENV)/bin/airflow db migrate >/dev/null && \
	$(AF_VENV)/bin/airflow dags test lakehouse_daily $(DAY)

clean:
	rm -rf build warehouse .airflow dbt/target dbt/logs
