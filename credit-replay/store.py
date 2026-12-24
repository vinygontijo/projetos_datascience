"""Atomic ingestion and time-travel queries over two normalized change feeds."""

import hashlib
import json
import re
import sqlite3
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
AUDIT = (HERE / "audit.sql").read_text(encoding="utf-8")
SCHEMA = (HERE / "schema.sql").read_text(encoding="utf-8")
SQL_FIELDS = ("lsn", "seq", "op", "authorization_id", "account_id", "decided_at", "amount_cents")
MONGO_FIELDS = ("event_id", "account_id", "effective_at", "revision", "limit_cents")


def connect(path=":memory:", *, readonly=False):
    if readonly:
        db = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)
    else:
        db = sqlite3.connect(path, timeout=10)
        db.executescript(SCHEMA)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    return db


def _identifier(value):
    return isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9_.:-]{1,120}", value)


def _number(value, minimum=0):
    # bool is an int subclass in Python. Accepting true as one cent is a bug.
    return type(value) is int and minimum <= value < 2**63


def validate(row):
    if not isinstance(row, dict) or row.get("source") not in ("sqlserver", "mongodb"):
        raise ValueError("unknown source")
    sql = row["source"] == "sqlserver"
    fields = SQL_FIELDS if sql else MONGO_FIELDS
    if set(row) != {"source", *fields}:
        raise ValueError("unexpected or missing fields")
    for key in fields:
        if key.endswith("_id") and not _identifier(row[key]):
            raise ValueError(f"invalid {key}")
    stamp = row["decided_at" if sql else "effective_at"]
    if not isinstance(stamp, str) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", stamp
    ):
        raise ValueError("expected UTC time with second precision")
    datetime.fromisoformat(stamp[:-1])  # Reject impossible dates.
    if sql:
        for key in ("lsn", "seq"):
            if not isinstance(row[key], str) or not re.fullmatch(r"[0-9a-f]{20}", row[key]):
                raise ValueError(f"invalid {key}")
        if row["op"] not in ("upsert", "delete") or not _number(row["amount_cents"]):
            raise ValueError("invalid operation or amount")
    elif not _number(row["revision"], 1) or (
        row["limit_cents"] is not None and not _number(row["limit_cents"])
    ):
        raise ValueError("invalid revision or limit")


def _append(db, batch_id, row):
    # Identical retries are harmless. Reusing an identity with different data
    # means the capture contract broke. Fail the whole batch in that case.
    if row["source"] == "sqlserver":
        fields = SQL_FIELDS
        existing = db.execute(
            "SELECT * FROM authorizations WHERE lsn=:lsn AND seq=:seq "
            "AND authorization_id=:authorization_id", row
        ).fetchone()
        insert = """INSERT INTO authorizations
                    (lsn, seq, op, authorization_id, account_id, decided_at, amount_cents, batch_id)
                    VALUES (:lsn, :seq, :op, :authorization_id, :account_id, :decided_at,
                            :amount_cents, :batch_id)"""
    else:
        fields = MONGO_FIELDS
        existing = db.execute(
            "SELECT * FROM revisions WHERE event_id=:event_id", row
        ).fetchone()
        insert = """INSERT INTO revisions
                    (event_id, account_id, effective_at, revision, limit_cents, batch_id)
                    VALUES (:event_id, :account_id, :effective_at, :revision, :limit_cents, :batch_id)"""
    if existing:
        if any(existing[k] != row[k] for k in fields):
            raise ValueError("source identity reused with a different payload")
        return 0
    try:
        db.execute(insert, {**row, "batch_id": batch_id})
    except sqlite3.IntegrityError as exc:
        raise ValueError("conflicting business revision") from exc
    return 1


def ingest(db, name, rows):
    """Write one bounded batch. The caller owns source checkpointing after commit."""
    if not _identifier(name):
        raise ValueError("invalid batch name")
    rows = list(rows)
    if not rows:
        raise ValueError("empty batch")
    canonical = json.dumps(rows, sort_keys=True, separators=(",", ":"), allow_nan=False)
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    with db:
        db.execute("BEGIN IMMEDIATE")
        prior = db.execute("SELECT * FROM batches WHERE name=?", (name,)).fetchone()
        if prior:
            if prior["fingerprint"] != digest:
                raise ValueError("batch name reused with different content")
            return prior["batch_id"]
        batch_id = db.execute(
            "INSERT INTO batches(name, fingerprint, received, accepted) VALUES (?, ?, ?, 0)",
            (name, digest, len(rows)),
        ).lastrowid
        accepted = 0
        for i, row in enumerate(rows, 1):
            try:
                validate(row)
                accepted += _append(db, batch_id, row)
            except ValueError as exc:
                raise ValueError(f"{name}, row {i}: {exc}") from exc
        db.execute("UPDATE batches SET accepted=? WHERE batch_id=?", (accepted, batch_id))
    return batch_id


def snapshot(db, batch_name=None):
    if batch_name is None:
        batch = db.execute("SELECT * FROM batches ORDER BY batch_id DESC LIMIT 1").fetchone()
    else:
        batch = db.execute("SELECT * FROM batches WHERE name=?", (batch_name,)).fetchone()
    if not batch:
        raise ValueError("unknown batch or empty store")
    return [dict(row) for row in db.execute(AUDIT, {"cutoff": batch["batch_id"]})]


def changes(before, after):
    """Include provenance-only changes so a reviewer can see replaced evidence."""
    old = {r["authorization_id"]: r for r in before}
    new = {r["authorization_id"]: r for r in after}
    return [
        {"authorization_id": key, "before": old.get(key), "after": new.get(key)}
        for key in sorted(old.keys() | new.keys()) if old.get(key) != new.get(key)
    ]
