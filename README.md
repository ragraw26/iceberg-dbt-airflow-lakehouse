# Iceberg + dbt + Airflow lakehouse

A small but complete lakehouse you can run on a laptop in about two minutes, with no Docker and no cloud account. Raw data lands in **Apache Iceberg** tables. **dbt** builds, tests and documents the models. **Airflow** orchestrates the whole thing as a daily write-audit-publish pipeline, and tested marts are published back to Iceberg.

The business case is a fictional streaming subscription service: monthly recurring revenue (MRR) with a full movement bridge, cohort retention, a Type 2 customer dimension and daily viewing engagement.

![ci](https://github.com/ragraw26/iceberg-dbt-airflow-lakehouse/actions/workflows/ci.yml/badge.svg)

## Architecture

```mermaid
flowchart LR
    subgraph Ingest
        G[Synthetic feed<br/>late + duplicate events] --> R[(Iceberg raw<br/>partitioned by _ingest_date)]
    end
    subgraph "dbt (DuckDB engine)"
        R --> S[staging<br/>dedupe, clean, type]
        S --> I[intermediate<br/>plan periods, customer x month]
        I --> M[marts<br/>MRR, retention, SCD2, engagement]
        M --> T{tests<br/>data + unit + reconciliation}
    end
    T -- all pass --> P[(Iceberg analytics<br/>published marts)]
    T -- any fail --> X[run stops,<br/>nothing published]
    P --> E[expire old snapshots<br/>weekly]
```

The Airflow DAG (`airflow/dags/lakehouse_daily.py`) runs those steps in order:

`ingest_raw` → `dbt_build_staging` → `dbt_build_marts` → `publish_marts` → `expire_snapshots` (Sundays)

## What it demonstrates

| Problem | How it's handled | Where |
|---|---|---|
| Re-runs and backfills double-loading data | Each day replaces exactly one Iceberg partition (`overwrite` with a partition filter), so loads are idempotent | `lakehouse/ingest.py` |
| Events arriving days late | The incremental model finds every date touched by newly ingested rows and rebuilds only those dates (`delete+insert` on `event_date`) | `fct_viewing_daily.sql` |
| Duplicate deliveries | First delivery wins per `event_id` in staging; a uniqueness test guards it | `stg_viewing_events.sql` |
| Bad data reaching consumers | Write-audit-publish: marts reach the Iceberg `analytics` namespace only after every dbt test passes | DAG + `lakehouse/publish.py` |
| Incremental drift | A singular test compares the incremental model with a full recompute on every run | `tests/assert_viewing_daily_matches_staging.sql` |
| Revenue numbers that don't tie out | The MRR bridge must reconcile: opening + movements = closing, and each opening = last month's close | `tests/assert_mrr_bridge_reconciles.sql` |
| Business logic regressions | dbt unit tests pin MRR movement classification and late-data rebuild behavior | `models/marts/_marts.yml` |
| Customer history | SCD2 built from the full CDC log rather than a dbt snapshot, so it is deterministic and backfill-safe | `dim_customers.sql` |
| Tracing a table version to a run | Every Iceberg commit carries the Airflow `run_id` in its snapshot properties | `lakehouse cli history` |
| Metadata growth | Weekly snapshot expiry with a time-travel window, always keeping the latest snapshots | `lakehouse/maintain.py` |
| Rewriting a big table for a small change | The engagement mart is partitioned by month, and publish rewrites only the months that changed | `lakehouse/publish.py` |

## Quick start

Needs Python 3.11+ and `make`.

```bash
make setup     # virtualenv with dbt, DuckDB and PyIceberg
make demo      # backfill Jan-May, dbt build, publish, then one incremental day
make test      # python tests (idempotency, determinism, late data)
```

Run the real Airflow DAG once, end to end (Airflow gets its own virtualenv so its dependencies never clash with dbt's):

```bash
make airflow-setup
make airflow-test DAY=2025-06-01
```

Look at Iceberg history and time travel:

```bash
.venv/bin/python -m lakehouse.cli history analytics.fct_mrr_monthly
.venv/bin/python -m lakehouse.cli history analytics.fct_mrr_monthly --as-of <snapshot_id>
```

## Models

| Layer | Model | Grain | Notes |
|---|---|---|---|
| staging | `stg_customers` | customer version | CDC log, exact re-deliveries dropped |
| staging | `stg_subscription_events` | event | start, upgrade, downgrade, cancel, reactivate |
| staging | `stg_payments` | payment attempt | |
| staging | `stg_viewing_events` | event | deduplicated, first delivery wins |
| intermediate | `int_subscription_periods` | plan period | event stream turned into valid_from / valid_to spans |
| intermediate | `int_customer_months` | customer x month | plan in force at month end |
| marts | `fct_mrr_monthly` | customer x month | MRR plus movement: new, expansion, contraction, churn, reactivation, retained |
| marts | `agg_cohort_retention` | cohort x months since start | |
| marts | `dim_customers` | customer version (SCD2) | `is_current` flag and current plan |
| marts | `fct_viewing_daily` | customer x day | incremental, late-data aware |

Every build runs 35 data tests and 2 unit tests: not-null, unique, accepted values, relationships, two custom generic tests and two reconciliation tests.

## Design choices

**DuckDB as the engine, Iceberg as the storage.** Iceberg is engine-agnostic, which is the point of it. Here dbt-duckdb reads the raw Iceberg tables through PyIceberg, so the project runs anywhere Python does. In production the same tables and catalog would be read by Spark, Trino, Athena or Snowflake, and the dbt models would move to that adapter with small dialect changes.

**A local catalog that swaps out cleanly.** The catalog is a SQLite-backed Iceberg SQL catalog. Set `LAKEHOUSE_CATALOG_TYPE`, `LAKEHOUSE_CATALOG_URI` and `LAKEHOUSE_CATALOG_WAREHOUSE` to point the same code at AWS Glue, a REST catalog or S3 without code changes.

**SCD2 from history, not snapshots.** dbt snapshots only see state at run time, so two changes in one batch collapse into one and a backfill can't rebuild the past. Building the dimension from the CDC log fixes both.

**Late data rebuilds whole dates.** Merging individual late rows into aggregates is fragile. Rebuilding every affected date with `delete+insert` is simple, idempotent and easy to reason about, and a test proves it matches a full recompute.

**Separate environments for Airflow and dbt.** The DAG calls dbt and the pipeline CLI from their own virtualenv (`LAKEHOUSE_PYTHON`, `LAKEHOUSE_DBT`), a common way to avoid dependency conflicts in real deployments.

## Data

All data is synthetic and generated deterministically (`lakehouse/generate.py`, seed 42), so every run produces the same numbers. The feed is deliberately messy: about 6% of viewing events arrive one or two days late, about 1% are re-sent, and customer profiles change over time.

## Project layout

```
lakehouse/        ingestion, publish, maintenance and history CLI (PyIceberg)
dbt/              dbt project: sources, staging, intermediate, marts, tests, macros
airflow/dags/     the daily write-audit-publish DAG
tests/            pytest: pipeline behavior and DAG integrity
.github/          CI: lint, tests, full backfill + dbt build + publish, DAG checks
```

## Author

Rajat Agrawal · [Portfolio](https://ragraw26.github.io) · [LinkedIn](https://www.linkedin.com/in/ragraw26)
