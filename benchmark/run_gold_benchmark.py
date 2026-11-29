#!/usr/bin/env python3
"""Build the isolated Chicago Crimes benchmark and compare Gold district analytics."""

from __future__ import annotations

import hashlib
import json
import os
import statistics
import subprocess
import sys
import time
from datetime import date
from pathlib import Path

import psycopg
import requests

ROOT = Path(__file__).resolve().parents[1]
API_BASE_URL = os.environ.get("API_BASE_URL", "https://data.cityofchicago.org").rstrip("/")
DATASET_ID = "ijzp-q8t2"
TARGET_BRONZE_ROWS = int(os.environ.get("BENCHMARK_TARGET_ROWS", "1230000"))
REPETITIONS = int(os.environ.get("BENCHMARK_REPETITIONS", "3"))
START_DATE = date(2001, 1, 1)
RESULTS_DIR = ROOT / "benchmark" / "results"


def monthly_counts() -> list[tuple[str, int]]:
    response = requests.get(
        f"{API_BASE_URL}/resource/{DATASET_ID}.json",
        params={
            "$select": "date_trunc_ym(date) AS month, count(*) AS row_count",
            "$where": "date >= '2001-01-01T00:00:00'",
            "$group": "month",
            "$order": "month",
            "$limit": "5000",
        },
        timeout=90,
    )
    response.raise_for_status()
    rows = response.json()
    counts = [(str(row["month"])[:7], int(row["row_count"])) for row in rows]
    if not counts:
        raise RuntimeError("Socrata returned no monthly Chicago Crimes counts")
    return counts


def choose_end_date(counts: list[tuple[str, int]]) -> tuple[date, int]:
    cumulative = 0
    choices: list[tuple[int, str, int]] = []
    for month, count in counts:
        cumulative += count
        choices.append((abs(cumulative - TARGET_BRONZE_ROWS), month, cumulative))
    _, month, estimated = min(choices)
    year, number = (int(part) for part in month.split("-"))
    if number == 12:
        end = date(year, 12, 31)
    else:
        from calendar import monthrange
        end = date(year, number, monthrange(year, number)[1])
    return end, estimated


def connection() -> psycopg.Connection:
    required = ("POSTGRES_HOST", "POSTGRES_DB", "POSTGRES_USER")
    missing = [key for key in required if not os.environ.get(key)]
    if missing:
        raise RuntimeError(f"Missing database settings: {', '.join(missing)}")
    return psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ.get("POSTGRES_PASSWORD") or None,
        autocommit=True,
    )


def statements(path: Path) -> list[str]:
    source = "\n".join(
        line for line in path.read_text().splitlines()
        if not line.lstrip().startswith("--")
    )
    return [part.strip() for part in source.split(";") if part.strip()]


def explain(conn: psycopg.Connection, query: str) -> tuple[float, dict]:
    result = conn.execute(
        "EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT JSON) " + query.rstrip().rstrip(";")
    ).fetchone()[0]
    if isinstance(result, str):
        result = json.loads(result)
    root = result[0]
    return float(root["Execution Time"]), root


def node_summary(plan: dict) -> list[dict]:
    nodes: list[dict] = []

    def visit(node: dict) -> None:
        nodes.append({
            "node": node.get("Node Type"),
            "relation": node.get("Relation Name"),
            "actual_rows": node.get("Actual Rows"),
            "loops": node.get("Actual Loops"),
            "shared_hit_blocks": node.get("Shared Hit Blocks", 0),
            "shared_read_blocks": node.get("Shared Read Blocks", 0),
        })
        for child in node.get("Plans", []):
            visit(child)

    visit(plan["Plan"])
    return nodes


def benchmark_query(conn: psycopg.Connection, query: str) -> dict:
    # One warm-up, then three measured EXPLAIN ANALYZE executions.
    explain(conn, query)
    timings: list[float] = []
    representative_plan: dict | None = None
    for _ in range(REPETITIONS):
        elapsed, representative_plan = explain(conn, query)
        timings.append(round(elapsed, 3))
    assert representative_plan is not None
    return {
        "runs_ms": timings,
        "median_ms": round(statistics.median(timings), 3),
        "plan": representative_plan,
        "nodes": node_summary(representative_plan),
    }


def result_fingerprint(conn: psycopg.Connection, query: str) -> tuple[int, str]:
    rows = conn.execute(query).fetchall()
    payload = json.dumps(rows, default=str, separators=(",", ":"), ensure_ascii=False)
    return len(rows), hashlib.sha256(payload.encode("utf-8")).hexdigest()


def write_report(data: dict) -> None:
    before = data["district_query"]["before"]
    after = data["district_query"]["after"]
    speedup = before["median_ms"] / after["median_ms"] if after["median_ms"] else 0
    improvement = (1 - after["median_ms"] / before["median_ms"]) * 100 if before["median_ms"] else 0
    baseline_lines = "\n".join(
        f"| {item['number']} | {item['label']} | {item['median_ms']:.3f} |"
        for item in data["baseline_queries"]
    )
    plan_lines = lambda items: "\n".join(
        f"- {item['node']}: {item['actual_rows']} rows, {item['loops']} loop(s), "
        f"{item['shared_hit_blocks']} shared hits, {item['shared_read_blocks']} shared reads"
        for item in items
    )
    report = f"""# Gold analytics performance report

> Generated by `python benchmark/run_gold_benchmark.py`. Measurements are from the isolated CI PostgreSQL instance; do not replace them with estimates.

## Database setup

- Source: Chicago Data Portal, Socrata dataset `{DATASET_ID}` ({API_BASE_URL}/resource/{DATASET_ID}.json).
- Database: `{data['database']['name']}`; PostgreSQL: `{data['database']['version']}`.
- Load window: `{data['load']['start_date']}` through `{data['load']['end_date']}` (inclusive).
- Target Bronze size: {data['load']['target_bronze_rows']:,}; API monthly estimate: {data['load']['estimated_api_rows']:,}.
- Pipeline run ID: `{data['load']['run_id']}`.
- Quality gate threshold: `1.0` for this isolated historical benchmark only; invalid records remain quarantined.
- Before timing: `VACUUM (ANALYZE) gold.fact_crimes`, then `ANALYZE` on the Gold dimensions.
- Repetitions: one warm-up plus {REPETITIONS} measured executions per query. Reported values are medians of `EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT JSON)` execution times. Cache state is not reset between runs.

## Actual layer row counts

| Layer/table | Rows |
|---|---:|
| Bronze `bronze.raw_records` (Chicago endpoint) | {data['row_counts']['bronze']:,} |
| Silver `silver.crimes` | {data['row_counts']['silver']:,} |
| Gold `gold.fact_crimes` | {data['row_counts']['gold']:,} |
| Gold `gold.dim_location` | {data['row_counts']['dim_location']:,} |
| Gold `gold.dim_crime_type` | {data['row_counts']['dim_crime_type']:,} |
| Gold `gold.dim_date` | {data['row_counts']['dim_date']:,} |

## Baseline query comparison

The four statements in `sql/gold_analytics.sql` were benchmarked before selecting the district-ranking query for a targeted rewrite.

| Query | Description | Median execution (ms) |
|---:|---|---:|
{baseline_lines}

## Selected query and parameters

Query 3: district ranking by crime volume and arrest rate. It has no bind parameters; both versions use the same full Gold dataset and the same database instance.

### Original SQL

```sql
{data['district_query']['original_sql'].strip()}
```

### Optimized SQL

```sql
{data['district_query']['optimized_sql'].strip()}
```

## Before and after

| Metric | Before | After |
|---|---:|---:|
| Runs (ms) | {before['runs_ms']} | {after['runs_ms']} |
| Median (ms) | {before['median_ms']:.3f} | {after['median_ms']:.3f} |
| Speedup | 1.00x | {speedup:.2f}x |
| Median time change | — | {improvement:.1f}% |

- Result rows: {data['result_check']['before_rows']}.
- Identical result fingerprint: **{data['result_check']['identical']}**.
- SHA-256: `{data['result_check']['sha256_before']}`.

## Execution-plan observations

### Before

{plan_lines(before['nodes'])}

### After

{plan_lines(after['nodes'])}

The rewrite aggregates facts by `location_key` before joining to `gold.dim_location`. This preserves the district totals but reduces the number of rows entering the dimension join from one row per crime to one row per location version. The JSON plans below contain the complete node costs, actual rows, timing and buffer counters.

- Full baseline plans: [`benchmark/results/gold_benchmark.json`](../benchmark/results/gold_benchmark.json).
- Repeatable original SQL: [`benchmark/queries/district_ranking_before.sql`](../benchmark/queries/district_ranking_before.sql).
- Repeatable optimized SQL: [`benchmark/queries/district_ranking_after.sql`](../benchmark/queries/district_ranking_after.sql).
- Reproduction instructions: [`benchmark/README.md`](../benchmark/README.md).

## Reproduction notes

Use the workflow `.github/workflows/gold-benchmarks.yml` or follow `benchmark/README.md`. The workflow temporarily merges the current `docs/run-and-recovery` stack into the benchmark checkout to provide the still-open ingestion/orchestration code, while the PR itself remains based on `main`.
"""
    (ROOT / "docs" / "performance-report.md").write_text(report)


def main() -> int:
    if REPETITIONS < 3:
        raise ValueError("BENCHMARK_REPETITIONS must be at least 3")
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    end_date, estimated = choose_end_date(monthly_counts())
    start_text, end_text = START_DATE.isoformat(), end_date.isoformat()
    print(f"Selected backfill window {start_text}..{end_text}; monthly estimate={estimated:,}", flush=True)

    env = os.environ.copy()
    subprocess.run(
        [sys.executable, "-m", "pipeline", "run", "--mode", "backfill",
         "--start", start_text, "--end", end_text],
        cwd=ROOT, env=env, check=True,
    )

    with connection() as conn:
        counts = {
            "bronze": conn.execute(
                "SELECT count(*) FROM bronze.raw_records WHERE endpoint = %s", (DATASET_ID,)
            ).fetchone()[0],
            "silver": conn.execute("SELECT count(*) FROM silver.crimes").fetchone()[0],
            "gold": conn.execute("SELECT count(*) FROM gold.fact_crimes").fetchone()[0],
            "dim_location": conn.execute("SELECT count(*) FROM gold.dim_location").fetchone()[0],
            "dim_crime_type": conn.execute("SELECT count(*) FROM gold.dim_crime_type").fetchone()[0],
            "dim_date": conn.execute("SELECT count(*) FROM gold.dim_date").fetchone()[0],
        }
        version = conn.execute("SELECT version()").fetchone()[0]
        run_id = conn.execute(
            "SELECT run_id FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 1"
        ).fetchone()[0]
        conn.execute("VACUUM (ANALYZE) gold.fact_crimes")
        conn.execute("ANALYZE gold.dim_location")
        conn.execute("ANALYZE gold.dim_date")
        conn.execute("ANALYZE gold.dim_crime_type")

        baseline_sql = statements(ROOT / "benchmark" / "queries" / "gold_analytics_before.sql")
        if len(baseline_sql) != 4:
            raise RuntimeError(f"Expected four baseline Gold analytics statements, got {len(baseline_sql)}")
        labels = [
            "Monthly crime volume and month-over-month change",
            "Rolling seven-calendar-day crime count",
            "District ranking by crime volume and arrest rate",
            "Top five crime types per month",
        ]
        baseline = []
        for number, (label, query) in enumerate(zip(labels, baseline_sql, strict=True), 1):
            measured = benchmark_query(conn, query)
            baseline.append({"number": number, "label": label, **measured})
            print(f"Baseline query {number}: median {measured['median_ms']:.3f} ms", flush=True)

        before_sql = (ROOT / "benchmark" / "queries" / "district_ranking_before.sql").read_text()
        after_sql = (ROOT / "benchmark" / "queries" / "district_ranking_after.sql").read_text()
        before = baseline[2]
        after = benchmark_query(conn, after_sql)
        before_rows, before_hash = result_fingerprint(conn, before_sql)
        after_rows, after_hash = result_fingerprint(conn, after_sql)
        if (before_rows, before_hash) != (after_rows, after_hash):
            raise RuntimeError("Optimized district query does not return identical results")
        result = {
            "database": {"name": os.environ["POSTGRES_DB"], "version": version},
            "load": {
                "start_date": start_text, "end_date": end_text,
                "target_bronze_rows": TARGET_BRONZE_ROWS,
                "estimated_api_rows": estimated, "run_id": str(run_id),
            },
            "row_counts": counts,
            "baseline_queries": [
                {key: item[key] for key in ("number", "label", "runs_ms", "median_ms", "nodes")}
                for item in baseline
            ],
            "district_query": {
                "original_sql": before_sql, "optimized_sql": after_sql,
                "before": before, "after": after,
            },
            "result_check": {
                "before_rows": before_rows, "after_rows": after_rows,
                "identical": True, "sha256_before": before_hash, "sha256_after": after_hash,
            },
        }
        (RESULTS_DIR / "gold_benchmark.json").write_text(
            json.dumps(result, indent=2, default=str) + "\n"
        )
        write_report(result)
        print(json.dumps({
            "row_counts": counts,
            "baseline_medians_ms": [item["median_ms"] for item in baseline],
            "district_before_ms": before["median_ms"],
            "district_after_ms": after["median_ms"],
            "identical_results": True,
        }, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
