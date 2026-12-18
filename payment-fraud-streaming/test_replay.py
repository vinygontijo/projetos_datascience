import json
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession
from detector import run
from sample import event, write_fixture
from evaluate import counts


class ReplayTest(unittest.TestCase):
    def test_event_time_and_checkpoint_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_fixture(root)
            spark = (SparkSession.builder.master("local[2]")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
            try:
                for iteration in range(2):
                    if iteration:
                        # An event for a previously closed window. It must not create a new decision.
                        late = event("late", "late-buy", "N", 120, "approved", 50000)
                        (root / "input" / "late.jsonl").write_text(json.dumps(late), encoding="utf-8")
                    run(spark, root).awaitTermination()
                    rows = spark.read.parquet(str(root / "decisions")).collect()
                    self.assertEqual(len(rows), 8)
                    self.assertEqual({r.device_id: r.prior_declined_cards for r in rows},
                                     {"burst": 3, "repeat": 4, "family": 3, "kiosk": 2,
                                      "quick": 2, "reverse": 0, "retry": 1, "boundary": 0})
                    self.assertEqual({r.device_id for r in rows if r.review}, {"burst", "repeat", "family"})
                    self.assertEqual(counts(rows, 3), (2, 1, 2, 3))
                    self.assertEqual(counts(rows, 4), (1, 0, 3, 4))
                    with self.assertRaises(ValueError):
                        counts(rows[:-1], 3)
            finally:
                spark.stop()


if __name__ == "__main__":
    unittest.main()
