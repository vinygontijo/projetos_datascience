"""Replay the bundled case or ingest your own normalized NDJSON batches."""

import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path

from store import HERE, changes, connect, ingest, snapshot


def unique_keys(pairs):
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("repeated JSON key")
    return data


def read_batch(path):
    with Path(path).open(encoding="utf-8") as stream:
        for number, line in enumerate(stream, 1):
            try:
                yield json.loads(line, object_pairs_hook=unique_keys)
            except ValueError as exc:
                raise ValueError(f"{path}, line {number}: {exc}") from exc


def demo():
    with closing(connect()) as db:
        for name in ("close", "correction", "retry"):
            ingest(db, name, read_batch(HERE / "fixtures" / f"{name}.ndjson"))
        print("Authorization review  /  BRL  /  02 Feb 2026  /  UTC")
        print(f"{'ID':<10}{'Amount':>10}    {'At close':<16}{'Restated':<16}Evidence")
        old = snapshot(db, "close")
        new = snapshot(db, "correction")
        by_id = {r["authorization_id"]: r for r in new}
        for row in old:
            match = by_id.get(row["authorization_id"])
            status = match["verdict"] if match else "REMOVED"
            event = match["event_id"] if match else None
            cents = row["amount_cents"]
            money = f"{cents // 100:,}.{cents % 100:02}"
            print(f"{row['authorization_id']:<10}{money:>10}    {row['verdict']:<16}"
                  f"{status:<16}{row['event_id'] or '-'} -> {event or '-'}")
        print()
        for batch in db.execute("SELECT * FROM batches ORDER BY batch_id"):
            print(f"{batch['name']:12}  {batch['received']} received, {batch['accepted']} new")
        print(f"Rows changed by last delivery: {len(changes(new, snapshot(db)))}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command")
    load = commands.add_parser("load", help="atomically ingest a named batch")
    load.add_argument("database")
    load.add_argument("name")
    load.add_argument("file", type=Path)
    report = commands.add_parser("report", help="return a snapshot or the difference between two")
    report.add_argument("database")
    report.add_argument("--at", help="batch name (default: latest)")
    report.add_argument("--compare", help="baseline batch name")
    args = parser.parse_args()
    try:
        if args.command == "load":
            with closing(connect(args.database)) as db:
                bid = ingest(db, args.name, read_batch(args.file))
                print(f"{args.name} committed as batch {bid}")
        elif args.command == "report":
            with closing(connect(args.database, readonly=True)) as db:
                db.execute("BEGIN")
                rows = snapshot(db, args.at)
                if args.compare is not None:
                    rows = changes(snapshot(db, args.compare), rows)
                print(json.dumps(rows, indent=2))
        else:
            demo()
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
