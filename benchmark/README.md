# Gold performance benchmark

This benchmark creates an isolated PostgreSQL database, loads a reproducible ~1.23M-row slice of the public Chicago Crimes dataset through the project's Bronze → Silver → Gold pipeline, measures all four Gold analytics queries, and compares the district-ranking query before and after its aggregation rewrite.

## Requirements

- Python 3.12 and the project dependencies.
- PostgreSQL 17 (a disposable database; the benchmark backfill writes more than one million records).
- Network access to `data.cityofchicago.org`.
- The pipeline and orchestration code available on `main`.

## Run in GitHub Actions

The workflow runs for pull requests targeting `main` when benchmark-related files change. For a `pull_request` event, `actions/checkout` checks out GitHub's synthetic PR merge ref (`refs/pull/<number>/merge`): the PR head merged with its current base branch. The workflow therefore tests the exact proposed changes together with `main`, without pinning a feature-branch ref or merging another branch into the checkout.

The workflow:

1. Starts PostgreSQL 17 in a dedicated service container.
2. Checks out the PR's GitHub-generated merge commit, so the benchmark exercises the PR plus the current `main`.
3. Chooses the month-end date whose cumulative Socrata monthly count is closest to 1,230,000 rows.
4. Runs `python benchmark/run_gold_benchmark.py`; the pipeline CLI applies migrations and executes ingestion, validation, the quality gate, Silver promotion and Gold loading.
5. Counts the actual rows in each layer, vacuums/analyzes the Gold tables, and measures all four analytics queries.
6. Executes the original and rewritten district query at least three times each, verifies identical result fingerprints, captures JSON plans and generates a performance report.
7. Uploads `docs/performance-report.md` and `benchmark/results/gold_benchmark.json` as the `gold-performance-benchmark` workflow artifact.

The workflow has `contents: read` permission. It does not commit generated files or push to the PR branch. Each run's newly generated report and plans are available from that run's Artifacts section. The checked-in `docs/performance-report.md` and `benchmark/results/gold_benchmark.json` retain the previously recorded benchmark measurements; a later run does not overwrite them.

The workflow sets `QUALITY_MAX_FAILURE_RATE=1.0` only in this throwaway benchmark database so historical data-quality failures do not prevent valid rows from reaching Silver and Gold. Invalid records remain quarantined and are included in the reported Bronze/Silver/Gold row-count differences. Do not use this threshold in production.

## Local reproduction

Ensure the pipeline code is available on your checkout, then prepare a fresh, empty PostgreSQL 17 database. Set the environment and run:

```bash
python -m pip install -e .
export POSTGRES_HOST=127.0.0.1 POSTGRES_PORT=5432
export POSTGRES_DB=gold_bench POSTGRES_USER=benchmark
export API_BASE_URL=https://data.cityofchicago.org
export QUALITY_MAX_FAILURE_RATE=1.0
python benchmark/run_gold_benchmark.py
```

Set `POSTGRES_PASSWORD` if the local PostgreSQL server requires it. Use only a disposable database: the script backfills more than one million records. Optional settings:

- `BENCHMARK_TARGET_ROWS` (default `1230000`).
- `BENCHMARK_REPETITIONS` (default `3`; values below 3 are rejected).

The script selects an inclusive month-end cutoff from live monthly API counts, runs the full backfill, records actual counts, performs `VACUUM (ANALYZE)`, captures `EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT JSON)`, and writes:

- `benchmark/results/gold_benchmark.json`: all four baseline query measurements and full plans, plus the before/after district plans and result checksum.
- `docs/performance-report.md`: generated report with row counts, medians, speedup, plan nodes and exact SQL.

A local run writes to the two paths above in your working tree. Do not commit over the checked-in reference measurements unless you intentionally want to replace them with a new reviewed benchmark snapshot.

The public dataset can change. Each generated report records the selected date window, API estimate, pipeline run ID, PostgreSQL version and actual database row counts so another teammate can reproduce and compare the same snapshot window.
