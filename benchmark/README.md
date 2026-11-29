# Gold performance benchmark

This benchmark creates an isolated PostgreSQL database, loads a reproducible ~1.23M-row slice of the public Chicago Crimes dataset through the actual Bronze → Silver → Gold pipeline, measures all four Gold analytics queries, and compares the district-ranking query before and after its aggregation rewrite.

## Requirements

- Python 3.12 and the project dependencies.
- PostgreSQL 17 (a disposable database; the benchmark backfill writes more than one million records).
- Network access to `data.cityofchicago.org`.
- The open orchestration stack from PR #15, which contains the CLI, run tracking, database connection helper and full pipeline runner. The GitHub Actions workflow fetches `docs/run-and-recovery` and merges it into a temporary CI checkout; it does not change this PR's base or branch history.

## Run in GitHub Actions

Push a change to `perf/gold-benchmarks` under one of the workflow's watched paths. The workflow:

1. Starts PostgreSQL 17 in a dedicated service container.
2. Temporarily merges the current `docs/run-and-recovery` branch to provide the pending pipeline orchestration modules.
3. Chooses the month-end date whose cumulative Socrata monthly count is closest to 1,230,000 rows.
4. Runs `python -m pipeline run --mode backfill`; the CLI applies migrations and executes ingestion, validation, the quality gate, Silver promotion and Gold loading.
5. Counts the actual rows in each layer, vacuums/analyzes the Gold tables, and measures all four starter queries.
6. Executes the original and rewritten district query at least three times each, verifies identical result fingerprints, saves both JSON plans and generates `docs/performance-report.md`.
7. Commits the generated report and plan JSON back to this branch and uploads them as a workflow artifact.

The workflow sets `QUALITY_MAX_FAILURE_RATE=1.0` only in this throwaway benchmark database so historical data-quality failures do not prevent valid rows from reaching Silver and Gold. Invalid records remain quarantined and are included in the reported Bronze/Silver/Gold row-count differences. Do not use this threshold in production.

## Local reproduction

Check out this branch and the prerequisite pipeline stack:

```bash
git fetch origin docs/run-and-recovery
git merge -X ours --no-edit origin/docs/run-and-recovery
python -m pip install -e .
export POSTGRES_HOST=127.0.0.1 POSTGRES_PORT=5432
export POSTGRES_DB=gold_bench POSTGRES_USER=benchmark
export API_BASE_URL=https://data.cityofchicago.org
export QUALITY_MAX_FAILURE_RATE=1.0
python benchmark/run_gold_benchmark.py
```

Set `POSTGRES_PASSWORD` if the local PostgreSQL server requires it. Use a fresh, empty database. Optional settings:

- `BENCHMARK_TARGET_ROWS` (default `1230000`).
- `BENCHMARK_REPETITIONS` (default `3`; values below 3 are rejected).

The script selects an inclusive month-end cutoff from live monthly API counts, runs the full backfill, records actual counts, performs `VACUUM (ANALYZE)`, captures `EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT JSON)`, and writes:

- `benchmark/results/gold_benchmark.json`: all four baseline query measurements and full plans, plus the before/after district plans and result checksum.
- `docs/performance-report.md`: generated report with row counts, medians, speedup, plan nodes and exact SQL.

The dataset is public and can change. The report records the selected date window, API estimate, pipeline run ID, PostgreSQL version and actual database row counts so another teammate can reproduce and compare the same snapshot window.
