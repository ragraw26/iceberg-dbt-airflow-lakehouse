"""Iceberg table maintenance: expire old snapshots.

Every overwrite and append creates a snapshot. Snapshots power time travel and
rollback, but keeping them forever grows metadata and pins old data files.
This keeps a time-travel window (default 7 days) and always at least the
latest few snapshots per table.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from .catalog import ANALYTICS, RAW, get_catalog


def expire_snapshots(retain_days: int = 7, retain_last: int = 5) -> dict[str, int]:
    catalog = get_catalog()
    cutoff_ms = int((datetime.now(UTC) - timedelta(days=retain_days)).timestamp() * 1000)
    expired: dict[str, int] = {}

    for namespace in (RAW, ANALYTICS):
        for identifier in catalog.list_tables(namespace):
            table = catalog.load_table(identifier)
            snapshots = sorted(table.snapshots(), key=lambda s: s.timestamp_ms)
            protected = {s.snapshot_id for s in snapshots[-retain_last:]}
            protected |= {ref.snapshot_id for ref in table.metadata.refs.values()}
            candidates = [
                s.snapshot_id for s in snapshots if s.timestamp_ms < cutoff_ms and s.snapshot_id not in protected
            ]
            if candidates:
                table.maintenance.expire_snapshots().by_ids(candidates).commit()
            expired[".".join(identifier)] = len(candidates)
    return expired
