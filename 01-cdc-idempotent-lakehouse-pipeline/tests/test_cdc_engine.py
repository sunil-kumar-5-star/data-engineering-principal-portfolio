import os
import sqlite3
import tempfile
import unittest
from src.cdc_engine import CDCEngine


class TestCDCEngine(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "test.db")
        self.dlq_path = os.path.join(self.tmp.name, "dlq.jsonl")
        self.events_path = os.path.join(os.path.dirname(__file__), "..", "sample_events.jsonl")

    def tearDown(self):
        self.tmp.cleanup()

    def test_idempotency_dlq_and_out_of_order(self):
        engine = CDCEngine(self.db_path, self.dlq_path)
        m1 = engine.process_batch(self.events_path)

        # First run: 3 applied (evt-001, evt-002, evt-004), 2 skipped (dup evt-002 + stale evt-003), 2 DLQ
        self.assertEqual(m1.applied, 3)
        self.assertEqual(m1.skipped_duplicate_or_stale, 2)
        self.assertEqual(m1.dlq_quarantined, 2)
        self.assertEqual(m1.schema_drift_events, 1)

        # Replay exact same batch -> 0 applied!
        m2 = engine.process_batch(self.events_path)
        self.assertEqual(m2.applied, 0)
        engine.close()

        conn = sqlite3.connect(self.db_path)
        active = conn.execute(
            "SELECT customer_id, credit_limit FROM dim_customer_scd2 WHERE is_current = 1 ORDER BY customer_id"
        ).fetchall()
        conn.close()
        self.assertEqual(active, [("CUST-100", 75000.0), ("CUST-200", 120000.0)])


if __name__ == "__main__":
    unittest.main()
