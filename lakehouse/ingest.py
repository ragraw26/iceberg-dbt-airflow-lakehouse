"""Land daily batches in the raw zone as Iceberg tables.

Each raw table is partitioned by ``_ingest_date``. Loading a day replaces exactly
that partition (``overwrite`` with a partition filter), so re-running a day or
backfilling a range is idempotent: you never get double-loaded data.
"""

from __future__ import annotations

import warnings
from datetime import UTC, date, datetime, timedelta

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import EqualTo

from .catalog import RAW, get_catalog
from .generate import simulate

# Overwriting an empty partition on first load is expected; keep logs quiet.
warnings.filterwarnings("ignore", message="Delete operation did not match any records")

TS = pa.timestamp("us")
META = [("_ingest_date", pa.date32()), ("_loaded_at", TS)]

SCHEMAS: dict[str, pa.Schema] = {
    "customers": pa.schema(
        [
            ("customer_id", pa.string()),
            ("country", pa.string()),
            ("acquisition_channel", pa.string()),
            ("email_opt_in", pa.bool_()),
            ("signup_date", pa.date32()),
            ("updated_at", TS),
            *META,
        ]
    ),
    "subscription_events": pa.schema(
        [
            ("event_id", pa.string()),
            ("customer_id", pa.string()),
            ("event_type", pa.string()),
            ("plan_id", pa.string()),
            ("event_ts", TS),
            *META,
        ]
    ),
    "payments": pa.schema(
        [
            ("payment_id", pa.string()),
            ("customer_id", pa.string()),
            ("amount", pa.float64()),
            ("currency", pa.string()),
            ("status", pa.string()),
            ("paid_at", TS),
            *META,
        ]
    ),
    "viewing_events": pa.schema(
        [
            ("event_id", pa.string()),
            ("customer_id", pa.string()),
            ("title_id", pa.string()),
            ("device", pa.string()),
            ("event_ts", TS),
            ("watch_seconds", pa.int64()),
            *META,
        ]
    ),
}


def _ensure_table(catalog: Catalog, name: str):
    identifier = f"{RAW}.{name}"
    try:
        return catalog.load_table(identifier)
    except NoSuchTableError:
        table = catalog.create_table(
            identifier,
            schema=SCHEMAS[name],
            properties={"write.parquet.compression-codec": "zstd"},
        )
        with table.update_spec() as spec:
            spec.add_identity("_ingest_date")
        return catalog.load_table(identifier)


def _to_arrow(name: str, rows: list[dict], loaded_at: datetime) -> pa.Table:
    schema = SCHEMAS[name]
    records = [
        {
            **{k: v for k, v in r.items() if k != "ingest_date"},
            "_ingest_date": r["ingest_date"],
            "_loaded_at": loaded_at,
        }
        for r in rows
    ]
    return pa.Table.from_pylist(records, schema=schema)


def ingest_range(start: date, end: date, run_id: str = "manual") -> dict[str, int]:
    """Load every daily batch from ``start`` to ``end`` inclusive. Returns row counts."""
    catalog = get_catalog()
    batches = simulate(end).tables()
    loaded_at = datetime.now(UTC).replace(tzinfo=None)
    totals = {name: 0 for name in SCHEMAS}

    day = start
    while day <= end:
        for name, rows in batches.items():
            table = _ensure_table(catalog, name)
            day_rows = [r for r in rows if r["ingest_date"] == day]
            df = _to_arrow(name, day_rows, loaded_at)
            table.overwrite(
                df,
                overwrite_filter=EqualTo("_ingest_date", day.isoformat()),
                snapshot_properties={"lakehouse.run_id": run_id, "lakehouse.batch_date": day.isoformat()},
            )
            totals[name] += df.num_rows
        day += timedelta(days=1)
    return totals
