"""Iceberg catalog access.

Locally the catalog is a SQLite-backed Iceberg SQL catalog with data files on the
local filesystem, so the whole project runs on a laptop or in CI with no services.
Point the same code at AWS Glue or a REST catalog (Polaris, Nessie, Tabular-style)
by setting LAKEHOUSE_CATALOG_* environment variables; nothing else changes.
"""

from __future__ import annotations

import os
from pathlib import Path

from pyiceberg.catalog import Catalog, load_catalog

ROOT = Path(os.environ.get("LAKEHOUSE_HOME", Path(__file__).resolve().parents[1]))
WAREHOUSE = Path(os.environ.get("LAKEHOUSE_WAREHOUSE", ROOT / "warehouse"))

RAW = "raw"
ANALYTICS = "analytics"


def catalog_properties() -> dict[str, str]:
    """Catalog config, overridable with LAKEHOUSE_CATALOG_<KEY>=value."""
    props = {
        "type": "sql",
        "uri": f"sqlite:///{WAREHOUSE / 'catalog.db'}",
        "warehouse": f"file://{WAREHOUSE}",
    }
    prefix = "LAKEHOUSE_CATALOG_"
    for key, value in os.environ.items():
        if key.startswith(prefix):
            props[key[len(prefix) :].lower()] = value
    return props


def get_catalog() -> Catalog:
    props = catalog_properties()
    if props.get("type") == "sql":
        WAREHOUSE.mkdir(parents=True, exist_ok=True)
    catalog = load_catalog("lakehouse", **props)
    for namespace in (RAW, ANALYTICS):
        catalog.create_namespace_if_not_exists(namespace)
    return catalog
