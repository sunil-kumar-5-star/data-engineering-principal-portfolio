# Contract-Driven Data Quality & Statistical Anomaly Gate

Automated Data Contract enforcement and circuit-breaker gate that prevents silent data corruption from reaching production marts or Power BI semantic models.

---

## Real-World Problem
Most pipeline failures are **silent**: an upstream service stops emitting `payment_status = 'SETTLED'`, a daily feed drops 60% of its rows due to a partial API timeout, or a nullable column silently spikes from 0.5% to 45% NULLs. Airflow/ADF reports "Success (exit code 0)", and executive dashboards show wrong numbers for days until Finance notices.

---

## How This Solves It (10-15 YOE Design Choices)
- **JSON Data Contract (`contracts/orders_contract.json`):** Explicit agreement between Producer and Data Engineering defining required columns, allowed enum values, non-null thresholds, numeric bounds, and freshness SLAs.
- **Statistical Volume & Distribution Drift (Z-Score):** Compares today's batch row count and mean order value against a rolling historical baseline (`mean`, `stddev`). A `|z| > 3.0` drop triggers a `HARD_FAIL` circuit breaker even if the schema is 100% valid.
- **Severity-Tiered Circuit Breaker (`HARD_FAIL` vs. `WARN`):**
  - `HARD_FAIL` halts downstream table promotion (exit code `1` for Airflow/Dagster/GitHub Actions).
  - `WARN` logs an observability event without paging on-call at 3 AM for minor drift.
- **Structured Observability Log (`dq_audit_log.json`):** Emits machine-readable JSON metrics ready for Power BI or Grafana SLA tracking.

---

## Project Structure
```text
02-contract-driven-dq-observability-framework/
├── contracts/
│   └── orders_contract.json   # Producer-Consumer data contract & statistical baselines
├── src/
│   └── contract_gate.py       # Contract validator + Z-score anomaly detector + circuit breaker
├── tests/
│   └── test_contract_gate.py  # Unit tests for schema breach, Z-score volume drop & clean pass
└── README.md
```

## Run Locally & Verify Tests
```bash
python -m unittest discover -s tests -v
```
