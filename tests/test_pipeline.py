"""Pipeline tests: deterministic data, idempotent loads, late data handling."""

from __future__ import annotations

import importlib
from datetime import date

import pytest


@pytest.fixture()
def lakehouse(tmp_path, monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_WAREHOUSE", str(tmp_path / "warehouse"))
    import lakehouse.catalog as catalog
    import lakehouse.ingest as ingest

    importlib.reload(catalog)
    importlib.reload(ingest)
    return catalog, ingest


def test_simulation_is_deterministic_and_prefix_stable():
    from lakehouse.generate import simulate

    short = simulate(date(2025, 1, 20)).tables()
    long = simulate(date(2025, 2, 10)).tables()
    for name, rows in short.items():
        landed_by_20th = [r for r in long[name] if r["ingest_date"] <= date(2025, 1, 20)]
        assert rows == landed_by_20th, name


def test_feed_contains_late_and_duplicate_events():
    from lakehouse.generate import simulate

    events = simulate(date(2025, 2, 28)).viewing_events
    late = [e for e in events if e["ingest_date"] > e["event_ts"].date()]
    ids = [e["event_id"] for e in events]
    assert late, "expected late-arriving events"
    assert len(ids) > len(set(ids)), "expected re-sent duplicate events"


def test_reloading_a_day_is_idempotent(lakehouse):
    catalog, ingest = lakehouse
    ingest.ingest_range(date(2025, 1, 1), date(2025, 1, 5))
    table = catalog.get_catalog().load_table("raw.viewing_events")
    before = table.scan().to_arrow().num_rows

    ingest.ingest_range(date(2025, 1, 3), date(2025, 1, 3))
    after = catalog.get_catalog().load_table("raw.viewing_events").scan().to_arrow().num_rows
    assert before == after


def test_raw_tables_are_partitioned_by_ingest_date(lakehouse):
    catalog, ingest = lakehouse
    ingest.ingest_range(date(2025, 1, 1), date(2025, 1, 1))
    spec = catalog.get_catalog().load_table("raw.payments").spec()
    assert [f.name for f in spec.fields] == ["_ingest_date"]
