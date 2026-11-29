"""Inspect Iceberg snapshot history and time-travel to an earlier version."""

from __future__ import annotations

from datetime import UTC, datetime

from .catalog import get_catalog


def history(identifier: str, limit: int = 10) -> list[dict]:
    table = get_catalog().load_table(identifier)
    rows = []
    for snap in sorted(table.snapshots(), key=lambda s: s.timestamp_ms, reverse=True)[:limit]:
        summary = snap.summary
        extra = summary.additional_properties if summary else {}
        rows.append(
            {
                "snapshot_id": snap.snapshot_id,
                "committed_at": datetime.fromtimestamp(snap.timestamp_ms / 1000, tz=UTC).isoformat(timespec="seconds"),
                "operation": summary.operation.value if summary else None,
                "total_records": extra.get("total-records"),
                "run_id": extra.get("lakehouse.run_id"),
            }
        )
    return rows


def row_count_at(identifier: str, snapshot_id: int) -> int:
    """Time travel: count rows as of a given snapshot."""
    table = get_catalog().load_table(identifier)
    return table.scan(snapshot_id=snapshot_id).to_arrow().num_rows
