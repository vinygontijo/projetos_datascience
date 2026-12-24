"""Acceptance tests for the published example and its failure modes."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from replay import read_batch
from store import HERE, changes, connect, ingest, snapshot


def fixture(name):
    return list(read_batch(HERE / "fixtures" / f"{name}.ndjson"))


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.db = connect()
        self.addCleanup(self.db.close)
        self.close = fixture("close")
        self.correction = fixture("correction")
        ingest(self.db, "close", self.close)

    def test_never_look_ahead_and_use_inclusive_lower_boundary(self):
        _, at_boundary, missing, _ = snapshot(self.db)
        self.assertEqual((at_boundary["event_id"], at_boundary["limit_cents"]), ("M02", 120000))
        self.assertEqual((missing["verdict"], missing["limit_cents"]), ("NO_LIMIT", None))

    def test_past_report_survives_restatement_and_retry(self):
        original = snapshot(self.db)
        ingest(self.db, "correction", self.correction)
        restated = snapshot(self.db)
        self.assertEqual([r["verdict"] for r in restated],
                         ["OVER_LIMIT", "WITHIN_LIMIT", "WITHIN_LIMIT"])
        self.assertEqual(restated[0]["event_id"], "M04")
        self.assertEqual(restated[2]["limit_cents"], restated[2]["amount_cents"])
        diff = changes(original, restated)
        self.assertEqual([d["authorization_id"] for d in diff], ["A-101", "A-103", "A-104"])
        self.assertIsNone(diff[-1]["after"])
        ingest(self.db, "retry", fixture("retry"))
        self.assertEqual(snapshot(self.db), restated)
        self.assertEqual(snapshot(self.db, "close"), original)
        self.assertEqual([r[0] for r in self.db.execute("SELECT accepted FROM batches ORDER BY batch_id")],
                         [7, 3, 2])

    def test_retraction_and_zero_are_different(self):
        point = self.close[1]
        ingest(self.db, "zero", [dict(point, event_id="Z", revision=2, limit_cents=0)])
        self.assertEqual(snapshot(self.db)[1]["limit_cents"], 0)
        ingest(self.db, "remove", [dict(point, event_id="R", revision=3, limit_cents=None)])
        self.assertEqual(snapshot(self.db)[1]["event_id"], "M01")

    def test_duplicate_batch_and_reuse(self):
        self.assertEqual(ingest(self.db, "close", self.close), 1)
        with self.assertRaisesRegex(ValueError, "batch name"):
            ingest(self.db, "close", list(reversed(self.close)))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM batches").fetchone()[0], 1)

    def test_late_error_rolls_back_evidence_and_batch(self):
        original = snapshot(self.db)
        for bad in (dict(self.close[0], limit_cents=1), dict(self.close[3], amount_cents=1),
                    dict(self.close[0], event_id="different"), dict(self.close[1], revision=0)):
            with self.subTest(bad=bad), self.assertRaisesRegex(ValueError, "bad, row 2"):
                ingest(self.db, "bad", [self.correction[0], bad])
            self.assertEqual(snapshot(self.db), original)
            with self.assertRaises(ValueError):
                snapshot(self.db, "bad")
        ingest(self.db, "bad", self.correction)
        self.assertEqual(snapshot(self.db)[0]["event_id"], "M04")

    def test_reject_ambiguous_inputs(self):
        for field, value in [
            ("amount_cents", True), ("amount_cents", -1), ("amount_cents", 0.01),
            ("amount_cents", 2**63), ("extra", 1), ("decided_at", "2026-02-30T10:00:00Z"),
            ("decided_at", "2026-02-02T10:00:00+01:00"), ("seq", "0xf"), ("account_id", ""),
        ]:
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                ingest(self.db, "bad", [{**self.close[3], field: value}])

    def test_cli_reopens_store_and_returns_machine_readable_diff(self):
        with tempfile.TemporaryDirectory() as folder:
            database = Path(folder) / "review.db"

            def run(*args):
                return subprocess.check_output(
                    [sys.executable, HERE / "replay.py", *args], cwd=folder, text=True
                )

            for name in ("close", "correction"):
                run("load", database, name, HERE / "fixtures" / f"{name}.ndjson")
            self.assertEqual(json.loads(run("report", database, "--at", "close")), snapshot(self.db))
            diff = json.loads(run("report", database, "--compare", "close"))
            self.assertEqual(diff[0]["after"]["amount_cents"], 78000)
            bad = Path(folder) / "bad.ndjson"
            bad.write_text('{"revision":2, "revision":1}', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "repeated JSON key"):
                list(read_batch(bad))


if __name__ == "__main__":
    unittest.main()
