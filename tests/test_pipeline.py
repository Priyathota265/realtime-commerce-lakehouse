import sqlite3, sys, unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import pipeline

class TestPipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        pipeline.generate(n=5000, seed=7)
        cls.conn = sqlite3.connect(":memory:")
        cls.stats = pipeline.load_silver(cls.conn)
        pipeline.build_gold(cls.conn)

    def test_duplicates_and_invalid_removed(self):
        self.assertGreater(self.stats["duplicates_skipped"], 0)
        self.assertGreater(self.stats["quarantined"], 0)

    def test_idempotent_reload(self):
        again = pipeline.load_silver(self.conn)
        self.assertEqual(again["inserted"], 0)

    def test_quality_gates(self):
        _, failed = pipeline.quality_gates(self.conn, self.stats)
        self.assertEqual(failed, [])

    def test_gold_marts_populated(self):
        for table in ("gold_daily_revenue", "gold_customer_360", "gold_funnel"):
            n = self.conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            self.assertGreater(n, 0, table)

if __name__ == "__main__":
    unittest.main()
