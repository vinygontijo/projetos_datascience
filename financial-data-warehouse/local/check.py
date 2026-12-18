"""Exercise the project's SQL with Python and an in-memory SQLite database."""
import csv
from pathlib import Path
import re
import sqlite3
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
MODELS = (
    "int_event_history",
    "int_current_events",
    "fct_payment_reconciliation",
    "mart_daily_close",
)
REF = re.compile(r"\{\{\s*ref\('([a-z_]+)'\)\s*\}\}")


def sql(path):
    # Only simple dbt refs occur here. Unknown templating must fail explicitly.
    return REF.sub(r"\1", path.read_text(encoding="utf-8"))


def sandbox():
    db = sqlite3.connect(":memory:")
    for path in sorted((ROOT / "seeds").glob("*.csv")):
        with path.open(encoding="utf-8", newline="") as source:
            data = csv.DictReader(source)
            db.execute(f"""create table {path.stem} (
                event_id text, revision integer, business_day text, merchant_id text,
                payment_id text, currency text, amount_minor integer, event_state text
            )""")
            fields = [col[1] for col in db.execute(f"pragma table_info({path.stem})")]
            if fields != data.fieldnames:
                raise ValueError(f"Unexpected columns in {path.name}")
            rows = [[row[col] for col in fields] for row in data]
            for row in rows:
                row[1], row[6] = int(row[1]), int(row[6])
            db.executemany(f"insert into {path.stem} values (?,?,?,?,?,?,?,?)", rows)
    for name in MODELS:
        definition = sql(ROOT / "models" / (name + ".sql"))
        db.execute(f"create view {name} as {definition}")
    return db


class TestClose(unittest.TestCase):
    def setUp(self):
        self.db = sandbox()
        self.addCleanup(self.db.close)

    def query(self, statement):
        return self.db.execute(statement).fetchall()

    def test_all_dbt_singular_tests(self):
        tests = sorted((ROOT / "tests").glob("*.sql"))
        self.assertTrue(tests)
        for path in tests:
            with self.subTest(name=path.name):
                self.assertEqual(self.query(sql(path)), [])

    def test_expected_snapshot(self):
        self.assertEqual(self.query("""
            select business_day, merchant_id, currency, payment_count, ledger_minor,
                   processor_minor, net_variance_minor, absolute_variance_minor,
                   open_items, close_status
            from mart_daily_close order by business_day, merchant_id, currency
        """), [
            ("2026-02-01", "M1", "BRL", 4, 13300, 13300, 0, 400, 2, "REVIEW"),
            ("2026-02-01", "M1", "USD", 1, 6200, 6200, 0, 0, 0, "BALANCED"),
            ("2026-02-01", "M2", "BRL", 2, 1100, 1100, 0, 2200, 2, "REVIEW"),
            ("2026-02-02", "M1", "BRL", 1, 3000, 3000, 0, 0, 0, "BALANCED"),
        ])

    def test_exception_queue(self):
        self.assertEqual(self.query("""
            select merchant_id, payment_id, reconciliation_status, variance_minor
            from fct_payment_reconciliation where reconciliation_status <> 'MATCHED'
            order by merchant_id, payment_id
        """), [
            ("M1", "P02", "AMOUNT_MISMATCH", 200),
            ("M1", "P03", "AMOUNT_MISMATCH", -200),
            ("M2", "P01", "MISSING_SETTLEMENT", 1100),
            ("M2", "P09", "MISSING_LEDGER", -1100),
        ])

    def test_many_to_many_splits_and_refund(self):
        self.db.execute("""insert into ledger_events values
            ('L01',2,'2026-02-01','M1','P01','BRL',2000,'POSTED'),
            ('L09',1,'2026-02-01','M1','P01','BRL',8000,'POSTED')""")
        self.assertEqual(self.query("""
            select payment_id, ledger_entries, processor_entries, ledger_minor,
                   processor_minor, reconciliation_status
            from fct_payment_reconciliation
            where merchant_id = 'M1' and payment_id in ('P01', 'P04')
            order by payment_id
        """), [("P01", 2, 2, 10000, 10000, "MATCHED"),
               ("P04", 1, 1, -700, -700, "MATCHED")])

    def test_late_revision_repairs_old_day(self):
        self.db.execute("""insert into processor_events values
            ('S03',2,'2026-02-01','M1','P02','BRL',2500,'POSTED'),
            ('S04',2,'2026-02-01','M1','P03','BRL',1500,'POSTED')""")
        self.assertEqual(self.query("""
            select close_status, open_items from mart_daily_close
            where merchant_id='M1' and currency='BRL' and business_day='2026-02-01'
        """), [("BALANCED", 0)])

    def test_zero_entry_is_not_a_missing_entry(self):
        self.db.execute("""insert into ledger_events values
            ('L10',1,'2026-02-02','M1','P10','BRL',0,'POSTED')""")
        self.assertEqual(self.query("""
            select close_status, open_items, absolute_variance_minor
            from mart_daily_close where business_day='2026-02-02'
        """), [("REVIEW", 1, 0)])

    def test_ambiguous_revision_fails_contract(self):
        self.db.execute("""insert into processor_events
                           select * from processor_events where event_id='S01'""")
        self.assertEqual(self.query(sql(ROOT / "tests" / "event_contract.sql")),
                         [("PROCESSOR", "S01", 1)])

    def test_cross_currency_reference_never_matches(self):
        self.db.execute("""insert into processor_events values
            ('S08',2,'2026-02-02','M1','P08','USD',3000,'POSTED')""")
        self.assertEqual(self.query("""
            select currency, reconciliation_status from fct_payment_reconciliation
            where payment_id = 'P08' order by currency
        """), [("BRL", "MISSING_SETTLEMENT"), ("USD", "MISSING_LEDGER")])


if __name__ == "__main__":
    if "--report" in sys.argv:
        db = sandbox()
        cur = db.execute("select * from mart_daily_close order by 1,2,3")
        writer = csv.writer(sys.stdout, lineterminator="\n")
        writer.writerow([c[0] for c in cur.description])
        writer.writerows(cur)
        db.close()
    else:
        unittest.main(verbosity=2)
