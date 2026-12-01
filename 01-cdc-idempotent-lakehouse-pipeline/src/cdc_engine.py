"""
Fault-Tolerant, Idempotent CDC & SCD Type 2 Ingestion Engine.
Uses Python standard library (sqlite3, hashlib, json) so it runs cleanly anywhere
while modeling production Delta/Iceberg MERGE + DLQ + Schema Drift semantics.
"""

import argparse
import hashlib
import json
import os
import sqlite3
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple


REQUIRED_FIELDS = {"event_id", "op", "op_ts", "pk", "after"}
CORE_BUSINESS_COLS = ("customer_name", "email", "country", "credit_limit")


@dataclass
class BatchMetrics:
    total_read: int = 0
    applied: int = 0
    skipped_duplicate_or_stale: int = 0
    dlq_quarantined: int = 0
    schema_drift_events: int = 0


def compute_row_hash(payload: Dict) -> str:
    """Deterministic hash of business columns to suppress no-op SCD2 versions."""
    canonical = {col: payload.get(col) for col in CORE_BUSINESS_COLS}
    encoded = json.dumps(canonical, sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class CDCEngine:
    def __init__(self, db_path: str, dlq_path: str = "dlq_events.jsonl"):
        self.db_path = db_path
        self.dlq_path = dlq_path
        self.conn = sqlite3.connect(db_path)
        self._init_tables()

    def _init_tables(self) -> None:
        cur = self.conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS dim_customer_scd2 (
                surrogate_key   INTEGER PRIMARY KEY AUTOINCREMENT,
                customer_id     TEXT NOT NULL,
                customer_name   TEXT,
                email           TEXT,
                country         TEXT,
                credit_limit    REAL,
                extra_attrs     TEXT,
                row_hash        TEXT NOT NULL,
                valid_from      TEXT NOT NULL,
                valid_to        TEXT,
                is_current      INTEGER NOT NULL,
                last_op_ts      TEXT NOT NULL
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS cdc_processed_events (
                event_id        TEXT PRIMARY KEY,
                customer_id     TEXT NOT NULL,
                op_ts           TEXT NOT NULL,
                processed_at    TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        self.conn.commit()

    def _write_dlq(self, raw_line: str, reason: str) -> None:
        with open(self.dlq_path, "a", encoding="utf-8") as f:
            f.write(json.dumps({"reason": reason, "raw": raw_line}) + "\n")

    def _validate_event(self, evt: Dict) -> Tuple[bool, Optional[str], bool]:
        if not REQUIRED_FIELDS.issubset(evt.keys()):
            return False, f"Missing required fields: {REQUIRED_FIELDS - set(evt.keys())}", False
        if evt["op"] not in {"c", "u", "d"}:
            return False, f"Unsupported CDC op: {evt['op']}", False
        after = evt.get("after") or {}
        if evt["op"] in {"c", "u"} and not isinstance(after.get("credit_limit"), (int, float)):
            return False, "Breaking schema drift: credit_limit must be numeric", False

        # Detect additive schema drift (unexpected extra columns)
        extra_keys = set(after.keys()) - set(CORE_BUSINESS_COLS)
        return True, None, len(extra_keys) > 0

    def process_batch(self, events_path: str) -> BatchMetrics:
        metrics = BatchMetrics()
        cur = self.conn.cursor()

        with open(events_path, "r", encoding="utf-8") as f:
            for raw_line in f:
                line = raw_line.strip()
                if not line:
                    continue
                metrics.total_read += 1

                try:
                    evt = json.loads(line)
                except json.JSONDecodeError as exc:
                    self._write_dlq(line, f"Malformed JSON: {exc}")
                    metrics.dlq_quarantined += 1
                    continue

                valid, err_reason, has_drift = self._validate_event(evt)
                if not valid:
                    self._write_dlq(line, err_reason or "Validation failed")
                    metrics.dlq_quarantined += 1
                    continue

                if has_drift:
                    metrics.schema_drift_events += 1

                event_id = str(evt["event_id"])
                pk = str(evt["pk"])
                op_ts = str(evt["op_ts"])
                op = evt["op"]
                after = evt.get("after") or {}

                # 1. Exact replay / idempotency check
                cur.execute("SELECT 1 FROM cdc_processed_events WHERE event_id = ?", (event_id,))
                if cur.fetchone():
                    metrics.skipped_duplicate_or_stale += 1
                    continue

                # 2. Out-of-order stale event check against current active record
                cur.execute(
                    "SELECT surrogate_key, row_hash, last_op_ts FROM dim_customer_scd2 WHERE customer_id = ? AND is_current = 1",
                    (pk,),
                )
                current = cur.fetchone()
                if current and op_ts < current[2]:
                    # Older event arrived late; record event_id so we don't re-evaluate, but don't overwrite newer state
                    cur.execute(
                        "INSERT INTO cdc_processed_events (event_id, customer_id, op_ts) VALUES (?, ?, ?)",
                        (event_id, pk, op_ts),
                    )
                    metrics.skipped_duplicate_or_stale += 1
                    continue

                if op == "d":
                    if current:
                        cur.execute(
                            "UPDATE dim_customer_scd2 SET valid_to = ?, is_current = 0, last_op_ts = ? WHERE surrogate_key = ?",
                            (op_ts, op_ts, current[0]),
                        )
                else:
                    new_hash = compute_row_hash(after)
                    if current and current[1] == new_hash:
                        # No-op update: business values unchanged
                        cur.execute(
                            "INSERT INTO cdc_processed_events (event_id, customer_id, op_ts) VALUES (?, ?, ?)",
                            (event_id, pk, op_ts),
                        )
                        metrics.skipped_duplicate_or_stale += 1
                        continue

                    if current:
                        cur.execute(
                            "UPDATE dim_customer_scd2 SET valid_to = ?, is_current = 0 WHERE surrogate_key = ?",
                            (op_ts, current[0]),
                        )

                    extra = {k: v for k, v in after.items() if k not in CORE_BUSINESS_COLS}
                    cur.execute(
                        """
                        INSERT INTO dim_customer_scd2 (
                            customer_id, customer_name, email, country, credit_limit,
                            extra_attrs, row_hash, valid_from, valid_to, is_current, last_op_ts
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, 1, ?)
                        """,
                        (
                            pk,
                            after.get("customer_name"),
                            after.get("email"),
                            after.get("country"),
                            after.get("credit_limit"),
                            json.dumps(extra) if extra else None,
                            new_hash,
                            op_ts,
                            op_ts,
                        ),
                    )

                cur.execute(
                    "INSERT INTO cdc_processed_events (event_id, customer_id, op_ts) VALUES (?, ?, ?)",
                    (event_id, pk, op_ts),
                )
                metrics.applied += 1

        self.conn.commit()
        return metrics

    def close(self) -> None:
        self.conn.close()


def main():
    parser = argparse.ArgumentParser(description="Run Idempotent CDC Ingestion Engine")
    parser.add_argument("--events", required=True, help="Path to CDC JSONL file")
    parser.add_argument("--db", default="cdc_warehouse.db", help="SQLite warehouse path")
    parser.add_argument("--dlq", default="dlq_events.jsonl", help="DLQ output path")
    args = parser.parse_args()

    engine = CDCEngine(args.db, args.dlq)
    metrics = engine.process_batch(args.events)
    engine.close()
    print(f"Batch complete: {metrics}")


if __name__ == "__main__":
    main()
