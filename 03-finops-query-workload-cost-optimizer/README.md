# Cloud Data Warehouse FinOps & SQL Workload Cost Optimizer

Python query-history analyzer that attributes Snowflake / BigQuery / Fabric Warehouse spend by team, detects expensive SQL anti-patterns (`SELECT *`, unpartitioned fact scans, `CROSS JOIN` explosions, duplicate un-cached BI queries), and ranks remediation actions by monthly `$` savings.

---

## Real-World Problem
Cloud warehouse bills routinely double or triple within 6 months of adoption—not because data grew 3x, but because:
1. BI tools and analysts run `SELECT *` on 50-column wide fact tables without partition/date filters.
2. Scheduled dbt models or dashboards fire identical un-cached queries every 15 minutes on oversized `LARGE` / `F64` compute tiers.
3. Nobody can tell Finance *which team or dashboard* caused last month's `$18,000` compute spike.

---

## How This Solves It (10-15 YOE Design Choices)
- **SQL Anti-Pattern Static Analyzer:** Scans `query_text` for `SELECT *`, missing partition predicates (`WHERE date_key` / `WHERE created_at`) on large fact tables, `CROSS JOIN`, and `ORDER BY` without `LIMIT` on ad-hoc exploration.
- **Cost Attribution (`credits * $/credit`):** Rolls up compute cost by `team`, `warehouse_size`, and `query_hash` so FinOps and Engineering leads see the top 10% of queries driving 80% of spend.
- **Duplicate Query / Materialization Detector:** Flags `query_hash` patterns executed >10 times/day with high `bytes_scanned` as prime candidates for incremental materialization or Power BI aggregation tables.

---

## Project Structure
```text
03-finops-query-workload-cost-optimizer/
├── src/
│   └── workload_analyzer.py   # SQL anti-pattern detector + cost attribution + savings ranker
├── tests/
│   └── test_analyzer.py       # Unit tests for anti-pattern detection & cost rollup
├── sample_query_history.json  # Realistic warehouse query log
└── README.md
```

## Run Locally & Verify Tests
```bash
python -m unittest discover -s tests -v
python src/workload_analyzer.py --history sample_query_history.json
```
