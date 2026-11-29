"""Publish tested dbt marts to Iceberg (the "publish" step of write-audit-publish).

dbt builds and tests every model in DuckDB first. Only when ``dbt build`` passes
does the orchestrator call this step, so consumers reading the Iceberg tables in
the ``analytics`` namespace never see data that failed a test.

* Small marts are replaced atomically with ``overwrite`` (one new snapshot).
* ``fct_viewing_daily`` is partitioned by event_month; only months touched by the
  latest run are rewritten, via ``dynamic_partition_overwrite``.

Every snapshot is tagged with the orchestrator run id, so you can trace any
version of a table back to the pipeline run that produced it.
"""

from __future__ import annotations

import os
from pathlib import Path

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError

from .catalog import ANALYTICS, ROOT, get_catalog

DUCKDB_PATH = Path(os.environ.get("LAKEHOUSE_DUCKDB", ROOT / "build" / "lakehouse.duckdb"))

FULL_REFRESH_MARTS = ["dim_customers", "fct_mrr_monthly", "agg_cohort_retention"]
PARTITIONED_MART = "fct_viewing_daily"


def _normalize(df: pa.Table) -> pa.Table:
    """Widen small and unsigned integer types that Iceberg does not have."""
    fields = []
    for f in df.schema:
        t = f.type
        if pa.types.is_integer(t) and t.bit_width < 32:
            t = pa.int32()
        elif pa.types.is_unsigned_integer(t):
            t = pa.int64()
        fields.append(pa.field(f.name, t, nullable=True))
    return df.cast(pa.schema(fields))


def _load_or_create(catalog: Catalog, name: str, schema: pa.Schema, partition_by: str | None = None):
    identifier = f"{ANALYTICS}.{name}"
    try:
        table = catalog.load_table(identifier)
        with table.update_schema() as update:  # additive schema evolution
            update.union_by_name(schema)
        return catalog.load_table(identifier)
    except NoSuchTableError:
        table = catalog.create_table(identifier, schema=schema)
        if partition_by:
            with table.update_spec() as spec:
                spec.add_identity(partition_by)
        return catalog.load_table(identifier)


def publish(run_id: str = "manual") -> dict[str, int]:
    catalog = get_catalog()
    props = {"lakehouse.run_id": run_id, "lakehouse.step": "publish"}
    published: dict[str, int] = {}

    with duckdb.connect(str(DUCKDB_PATH), read_only=True) as con:
        for name in FULL_REFRESH_MARTS:
            df = _normalize(con.sql(f"select * from marts.{name}").to_arrow_table())
            table = _load_or_create(catalog, name, df.schema)
            table.overwrite(df, snapshot_properties=props)
            published[name] = df.num_rows

        # Only months that changed since the last publish are rewritten.
        last = None
        try:
            snapshot = catalog.load_table(f"{ANALYTICS}.{PARTITIONED_MART}").current_snapshot()
            if snapshot is not None:
                last = snapshot.summary.additional_properties.get("lakehouse.watermark")
        except NoSuchTableError:
            pass
        watermark_sql = f"date '{last}'" if last else "date '1900-01-01'"
        df = _normalize(
            con.sql(
                f"""
                select v.*, cast(date_trunc('month', v.event_date) as date) as event_month
                from marts.{PARTITIONED_MART} v
                where date_trunc('month', v.event_date) in (
                    select distinct date_trunc('month', event_date)
                    from marts.{PARTITIONED_MART}
                    where _max_ingest_date > {watermark_sql}
                )
                """
            ).to_arrow_table()
        )
        new_watermark = con.execute(f"select max(_max_ingest_date) from marts.{PARTITIONED_MART}").fetchone()[0]
        table = _load_or_create(catalog, PARTITIONED_MART, df.schema, partition_by="event_month")
        if df.num_rows:
            table.dynamic_partition_overwrite(
                df, snapshot_properties={**props, "lakehouse.watermark": str(new_watermark)}
            )
        published[PARTITIONED_MART] = df.num_rows

    return published
