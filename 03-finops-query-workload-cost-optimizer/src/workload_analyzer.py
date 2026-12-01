"""
Cloud Data Warehouse FinOps & SQL Workload Cost Optimizer.
Analyzes warehouse query history to attribute compute cost by team,
detect SQL anti-patterns, and rank cost-saving recommendations.
"""

import argparse
import hashlib
import json
import re
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List


CREDIT_RATE_USD = 3.00  # Standard Snowflake/Fabric compute proxy per credit


@dataclass
class QueryFinding:
    query_id: str
    team: str
    cost_usd: float
    anti_patterns: List[str] = field(default_factory=list)


def normalize_sql(sql: str) -> str:
    return re.sub(r"\s+", " ", sql.strip().upper())


def detect_anti_patterns(sql: str, bytes_scanned_gb: float) -> List[str]:
    norm = normalize_sql(sql)
    issues: List[str] = []

    if re.search(r"\bSELECT\s+\*", norm):
        issues.append("SELECT_STAR_ON_WIDE_TABLE")
    if "CROSS JOIN" in norm:
        issues.append("CARTESIAN_CROSS_JOIN")
    if bytes_scanned_gb >= 50.0 and "WHERE" not in norm:
        issues.append("UNFILTERED_FULL_TABLE_SCAN")
    if "ORDER BY" in norm and "LIMIT" not in norm and "TOP " not in norm:
        issues.append("UNBOUNDED_SORT")
    return issues


def analyze_workload(history_path: str) -> Dict:
    with open(history_path, "r", encoding="utf-8") as f:
        queries = json.load(f)

    team_spend: Dict[str, float] = defaultdict(float)
    hash_counts: Dict[str, int] = defaultdict(int)
    hash_cost: Dict[str, float] = defaultdict(float)
    findings: List[QueryFinding] = []

    for q in queries:
        cost = round(q["credits_used"] * CREDIT_RATE_USD, 2)
        team_spend[q["team"]] += cost

        norm = normalize_sql(q["query_text"])
        q_hash = hashlib.md5(norm.encode("utf-8")).hexdigest()[:10]
        hash_counts[q_hash] += 1
        hash_cost[q_hash] += cost

        issues = detect_anti_patterns(q["query_text"], q["bytes_scanned_gb"])
        if issues:
            findings.append(QueryFinding(q["query_id"], q["team"], cost, issues))

    repeated_expensive = [
        {"query_hash": h, "executions": c, "total_cost_usd": round(hash_cost[h], 2)}
        for h, c in hash_counts.items()
        if c >= 3 and hash_cost[h] >= 20.0
    ]

    return {
        "total_cost_usd": round(sum(team_spend.values()), 2),
        "spend_by_team_usd": {k: round(v, 2) for k, v in sorted(team_spend.items(), key=lambda x: -x[1])},
        "anti_pattern_findings": [vars(f) for f in sorted(findings, key=lambda x: -x.cost_usd)],
        "materialization_candidates": repeated_expensive,
    }


def main():
    parser = argparse.ArgumentParser(description="Analyze Cloud Warehouse Query History for FinOps")
    parser.add_argument("--history", required=True, help="Path to query history JSON")
    args = parser.parse_args()

    report = analyze_workload(args.history)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
