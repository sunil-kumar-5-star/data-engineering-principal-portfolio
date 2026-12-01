# Fault-Tolerant CDC & Schema-Evolution Ingestion Engine

Idempotent Change Data Capture (CDC) ingestion pipeline that consumes out-of-order Debezium-style JSON events, enforces schema drift policies, routes corrupt payloads to a Dead-Letter Queue (DLQ), and maintains SCD Type 2 history without duplicating rows on replay.

---

## Real-World Problem
Anyone who has run production CDC pipelines (Postgres/MySQL -> Kafka/Debezium -> Lakehouse) has hit these exact three failures at 2 AM:
1. **Consumer Replays & Duplicates:** After a worker OOM or network blip, the consumer re-reads the last offset window. A naive `INSERT` pipeline creates duplicate active records and inflates downstream revenue metrics.
2. **Out-of-Order Events:** An `UPDATE` from `10:05:02` arrives before the `INSERT` from `10:05:00`, or a `DELETE` tombstone arrives late.
3. **Silent Schema Drift:** An application team adds `loyalty_tier` or changes a field type in production without notifying Data Engineering, crashing the entire nightly batch.

---

## How This Solves It (10-15 YOE Design Choices)
- **Deterministic Idempotency (`event_id` + `op_ts` watermark):** Every event is deduplicated against a persistent watermark/state store. Re-running the exact same micro-batch twice yields zero duplicate rows.
- **Dead-Letter Queue (DLQ) Isolation:** A single malformed JSON record or missing primary key never fails the whole batch. It is quarantined into `dlq_events.jsonl` with the exact failure reason for replay after fix.
- **Explicit Schema Drift Policy:**
  - `additive` columns (e.g., new optional field) are logged and tracked without breaking the pipeline.
  - `breaking` changes (missing required column or incompatible type) route the offending record to DLQ.
- **SCD Type 2 with Row Hashing:** Computes a SHA-256 `row_hash` over business attributes so no-op updates (e.g., `updated_at` touched without actual value change) do not create unnecessary historical versions.

---

## Project Structure
```text
01-cdc-idempotent-lakehouse-pipeline/
├── src/
│   ├── __init__.py
│   └── cdc_engine.py          # Core idempotent CDC + SCD2 + DLQ + Schema Drift engine
├── tests/
│   └── test_cdc_engine.py     # Unit tests proving idempotency, DLQ routing & SCD2
├── sample_events.jsonl        # Realistic dirty CDC stream (dupes, out-of-order, corrupt, drift)
└── README.md
```

## Run Locally & Verify Tests
```bash
python -m unittest discover -s tests -v
python src/cdc_engine.py --events sample_events.jsonl --db cdc_warehouse.db
```
