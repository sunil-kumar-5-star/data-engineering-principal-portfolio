import os
import unittest
from src.workload_analyzer import analyze_workload, detect_anti_patterns


class TestWorkloadAnalyzer(unittest.TestCase):
    def test_detects_select_star_and_unfiltered_scan(self):
        issues = detect_anti_patterns("SELECT * FROM fact_orders", bytes_scanned_gb=120.0)
        self.assertIn("SELECT_STAR_ON_WIDE_TABLE", issues)
        self.assertIn("UNFILTERED_FULL_TABLE_SCAN", issues)

    def test_analyze_workload_cost_and_materialization(self):
        path = os.path.join(os.path.dirname(__file__), "..", "sample_query_history.json")
        report = analyze_workload(path)
        self.assertGreater(report["total_cost_usd"], 150.0)
        self.assertEqual(len(report["materialization_candidates"]), 1)
        self.assertIn("marketing-bi", report["spend_by_team_usd"])


if __name__ == "__main__":
    unittest.main()
