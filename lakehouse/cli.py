"""Command line entry point: python -m lakehouse.cli <command>."""

from __future__ import annotations

import argparse
import json
from datetime import date

from .history import history, row_count_at
from .ingest import ingest_range
from .maintain import expire_snapshots
from .publish import publish


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="lakehouse")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("ingest", help="land daily batches in the raw Iceberg zone")
    p.add_argument("--start", type=date.fromisoformat, required=True)
    p.add_argument("--end", type=date.fromisoformat, help="defaults to --start")
    p.add_argument("--run-id", default="manual")

    p = sub.add_parser("publish", help="publish tested dbt marts to Iceberg")
    p.add_argument("--run-id", default="manual")

    p = sub.add_parser("maintain", help="expire old Iceberg snapshots")
    p.add_argument("--retain-days", type=int, default=7)
    p.add_argument("--retain-last", type=int, default=5)

    p = sub.add_parser("history", help="show snapshot history for a table")
    p.add_argument("table", help="e.g. analytics.fct_mrr_monthly")
    p.add_argument("--as-of", type=int, help="snapshot id to time-travel to")

    args = parser.parse_args(argv)
    if args.command == "ingest":
        result = ingest_range(args.start, args.end or args.start, run_id=args.run_id)
    elif args.command == "publish":
        result = publish(run_id=args.run_id)
    elif args.command == "maintain":
        result = expire_snapshots(args.retain_days, args.retain_last)
    elif args.command == "history":
        result = (
            {"snapshot_id": args.as_of, "rows": row_count_at(args.table, args.as_of)}
            if args.as_of
            else history(args.table)
        )
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
