import csv
import os
import tempfile
import unittest
from src.contract_gate import DataContractGate


class TestDataContractGate(unittest.TestCase):
    def setUp(self):
        self.contract_path = os.path.join(
            os.path.dirname(__file__), "..", "contracts", "orders_contract.json"
        )
        self.gate = DataContractGate(self.contract_path)
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def _write_rows(self, filename: str, rows: list) -> str:
        path = os.path.join(self.tmp.name, filename)
        with open(path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["order_id", "customer_id", "order_ts", "amount_usd", "status"])
            writer.writeheader()
            writer.writerows(rows)
        return path

    def test_valid_batch_passes(self):
        rows = [
            {"order_id": f"ORD-{i}", "customer_id": f"C-{i%50}", "order_ts": "2026-12-01T10:00:00Z", "amount_usd": "125.50", "status": "SETTLED"}
            for i in range(980)
        ]
        res = self.gate.evaluate_csv(self._write_rows("good.csv", rows))
        self.assertTrue(res.passed)
        self.assertEqual(res.hard_failures, [])

    def test_volume_drop_triggers_circuit_breaker(self):
        # 200 rows vs 1000 baseline -> z = -10.0 (HARD_FAIL)
        rows = [
            {"order_id": f"ORD-{i}", "customer_id": "C-1", "order_ts": "2026-12-01T10:00:00Z", "amount_usd": "50.00", "status": "SETTLED"}
            for i in range(200)
        ]
        res = self.gate.evaluate_csv(self._write_rows("drop.csv", rows))
        self.assertFalse(res.passed)
        self.assertLess(res.z_score_volume, -3.0)


if __name__ == "__main__":
    unittest.main()
