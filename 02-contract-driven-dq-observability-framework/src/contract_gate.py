"""
Contract-Driven Data Quality & Statistical Anomaly Gate.
Validates schema, nullability, domain enums, numeric bounds, and Z-score volume drift.
Returns structured GateResult suitable for Airflow/Dagster circuit-breaker tasks.
"""

import csv
import json
from dataclasses import dataclass, field
from typing import Dict, List


@dataclass
class GateResult:
    dataset: str
    passed: bool
    row_count: int
    z_score_volume: float
    hard_failures: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)


class DataContractGate:
    def __init__(self, contract_path: str):
        with open(contract_path, "r", encoding="utf-8") as f:
            self.contract = json.load(f)

    def evaluate_csv(self, csv_path: str) -> GateResult:
        hard_failures: List[str] = []
        warnings: List[str] = []

        with open(csv_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            headers = set(reader.fieldnames or [])
            required = set(self.contract["required_columns"])
            missing_cols = required - headers
            if missing_cols:
                hard_failures.append(f"Missing required columns: {sorted(missing_cols)}")
                return GateResult(self.contract["dataset"], False, 0, 0.0, hard_failures, warnings)

            rows = list(reader)

        row_count = len(rows)
        baseline = self.contract["volume_baseline"]
        z_score = (row_count - baseline["mean_rows"]) / max(baseline["stddev_rows"], 1)

        if abs(z_score) > baseline["max_z_score"]:
            hard_failures.append(
                f"Volume anomaly: {row_count} rows (z={z_score:.2f}, limit=+/-{baseline['max_z_score']})"
            )

        not_null = self.contract["not_null_columns"]
        allowed = self.contract["allowed_values"]
        bounds = self.contract["numeric_bounds"]

        null_violations = 0
        enum_violations = 0
        bound_violations = 0

        for row in rows:
            for col in not_null:
                if row.get(col) in (None, "", "NULL"):
                    null_violations += 1
            for col, valid_set in allowed.items():
                if row.get(col) not in valid_set:
                    enum_violations += 1
            for col, b in bounds.items():
                try:
                    val = float(row[col])
                    if val < b["min"] or val > b["max"]:
                        bound_violations += 1
                except (ValueError, TypeError):
                    bound_violations += 1

        if null_violations:
            hard_failures.append(f"Nullability breach: {null_violations} NULL values in required columns")
        if enum_violations:
            hard_failures.append(f"Domain enum breach: {enum_violations} unexpected status values")
        if bound_violations:
            warnings.append(f"Numeric bound breach: {bound_violations} out-of-range amount_usd rows")

        return GateResult(
            dataset=self.contract["dataset"],
            passed=len(hard_failures) == 0,
            row_count=row_count,
            z_score_volume=round(z_score, 2),
            hard_failures=hard_failures,
            warnings=warnings,
        )
