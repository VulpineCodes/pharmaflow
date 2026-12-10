# PharmaFlow: Status

_Last verified: 2026-11-27 (America/New_York). All claims below were run locally._

## Audit re-verification (2026-10-28)

The checks behind this file were re-run on 2026-10-28 during the
final portfolio audit. Nothing below rests on the original run
alone.

- Tests: `.venv/bin/python -m pytest -q` returned **76 passed**
  in 33.20s (Python 3.12.3, pytest 9.1.1). Count by file: 12
  foundation, 10 SQLite store, 13 M3, 10 streaming, 9 API, 3
  benchmark correctness, 3 M7 gate, 7 M8, 9 M9.
- dbt: `dbt seed`, `dbt run`, and `dbt test` in `dbt/` (with
  `--profiles-dir .`) returned **PASS=2, PASS=3, PASS=8** again,
  matching the M3 result.
- Benchmark reproduction: `.venv/bin/python
  benchmarks/run_benchmarks.py` re-ran the same script and seed.
  At 50k rows it measured ingestion 4,481 rows/s and DuckDB
  analytics 0.868s, against the committed M7 figures of 6,993
  rows/s and 0.490s. The direction reproduced (50k analytics under
  one second, down from 61.610s), but the exact M7 numbers did not.
  Both runs are now recorded in `benchmarks/RESULTS.md`, and the
  headline claim is quoted as a range, not as a single exact
  figure. See the M6/M7 benchmark section below.
- Remote CI check: a read-only GitHub API check on 2026-10-28 for
  `.github/workflows/ci.yml` in `VulpineCodes/pharmaflow` returned
  that the path does not exist, and the same check for `.github`
  returned the same result. The workflow file is not on the public
  branch. CI has never run.
- Live CLI checks: `run-daily` on a fresh database printed
  `Recorded as pipeline run #1`, `pipeline-runs` listed it, and
  `stream-metrics` reported lag 4 for `reconciliation-v1` after
  producing the 4 sample events (per-partition lag all in
  partition 2, DLQ 0). These repeat the M8/M9 live checks on the
  current code.

## Verified

- Core ingestion / validation / quarantine / dedup / reconciliation / alerts /
  audit / metrics: **implemented, stdlib-only**.
- **M2 durable persistence (SQLite): implemented and tested.** `SqliteStore`
  (stdlib `sqlite3`) persists imported-file hashes, row hashes, inventory,
  sales, quarantine, and audit; schema creation is idempotent
  (`CREATE TABLE IF NOT EXISTS` plus a `schema_version` table, version 1
  before M9, version 2 from M9).
  Ingestion runs against `StoreProtocol`; the in-memory `PharmaStore`
  remains for unit tests and now implements the same interface.
- Tests: **214 passed** as of M22 (`python -m pytest -q` in the local
  venv, Python 3.12, pytest 9.1.1). That is 202 through M21 plus 12 M22
  replay-preview-by-id tests. See the M22 section below.
  Environment note: system pip is externally managed (PEP 668), so all
  M3 work ran in the gitignored `.venv/` (`python3 -m venv .venv`).
- CLI (in-memory): `python -m pharmaflow ingest sample_data/inventory.csv sample_data/sales.csv sample_data/inventory_with_errors.csv --today 2026-10-22`
  gives rows_in=15, valid=11, quarantined=3, duplicates_skipped=1, 4 alerts, audit entries=3.
- CLI (durable, two separate processes, same DB file):
  - Run 1: `python -m pharmaflow ingest sample_data/inventory.csv sample_data/inventory_with_errors.csv --db /tmp/pharmaflow-m2-demo.db --today 2026-10-22`
    gives inventory.csv valid=5; inventory_with_errors.csv valid=3, quarantined=3,
    duplicates_skipped=1; **Inventory SKUs loaded: 8**.
  - Run 2 (same command, new process): both files
    `already_imported=True`, `duplicates_skipped=5` and `7`, valid=0;
    **Inventory SKUs loaded: 8 (unchanged)**, quarantined rows still 3,
    audit entries grew 2 to 4 (`import_skipped_duplicate_file` recorded).
- Data-quality report: `python -m pharmaflow report --db /tmp/pharmaflow-m2-demo.db`
  gives totals rows_in=12, valid=8, quarantined=3, duplicates_skipped=1;
  inventory_with_errors.csv duplicate_rate=14.29%; quarantine reason
  breakdown: business_rule=1, required=1, type=1.

## M3: transformation + orchestration EXECUTED (2026-10-22)

### DuckDB analytics: EXECUTED

- `pip install duckdb` in `.venv`: **succeeded** (duckdb 2.0.0 wheel,
  `duckdb.__version__` reports 2.0.0).
- `pharmaflow/analytics.py`: loads the SQLite store into in-memory DuckDB,
  aggregates in SQL. CLI: `python -m pharmaflow analytics --db <file>`.
- **Hand-verified figures** (computed by hand from the CSVs *before*
  asserting them in tests; reference date 2026-10-22):
  - Total inventory value **943.60** = 120x4.50 + 8x3.20 + 45x6.00 +
    30x2.75 + 5x5.10. By derived category: Pain Relief **565.60**
    (540.00+25.60, 2 SKUs, qty 128), Vitamins & Rehydration 270.00,
    First Aid & Antiseptic 82.50, Respiratory 25.50.
    (Source data has **no category column**. Category is a documented,
    deterministic derivation from product name, not source data.)
  - Sales window = 2026-10-20 to 2026-10-21 = **2 days**. MED-001: sold 10,
    5.0/day, **24.0 days of stock**; MED-002: 3, 1.5/day, 5.3333 days;
    MED-004: 2, 1.0/day, 30.0 days; MED-003/MED-005: no sales,
    velocity 0, days-of-stock `None` (unknown, not infinite).
  - Expiry buckets: expired {MED-005, -51d, **25.50**}, 0-30 {MED-003,
    +19d, **270.00**}, 31-90 {}, 91-180 {MED-002, +144d, 25.60},
    over 180 {MED-001 +251d, MED-004 +466d, **622.50**}.
    Value at risk (expired plus 30 days or less) = **295.50**.

### dbt execution: RAN GREEN (real dbt, not just the fallback)

- Install: **one attempt**, `pip install dbt-duckdb` in `.venv`,
  **succeeded** (about 162s, within the attempt): dbt-core **1.12.6**,
  dbt-duckdb **1.11.0**.
- Configured `dbt/profiles.yml` (local DuckDB, no credentials) and seeds
  in `dbt/seeds/` (sample CSVs plus `_file_hash` and `_imported_at` columns).
- One fix was needed: `sources.yml` now sets `schema: main`. The first
  `dbt run` failed with `schema "raw" does not exist` because seeds land
  in DuckDB's `main` schema. After the fix:
  - `dbt seed`: **PASS=2** (raw_inventory 5 rows, raw_sales 3 rows)
  - `dbt run`: **PASS=3** (stg_inventory, stg_sales views;
    inventory_current table)
  - `dbt test`: **PASS=8** (all declared not_null/unique tests)
- Re-run on 2026-10-28 returned the same PASS=2/3/8 counts.
- **Fallback also executed:** `pharmaflow/transform.py` runs the same
  model SQL from `dbt/models/` via DuckDB (Jinja `source()` and `ref()`
  resolved) plus the same 8 schema checks as SQL. Model counts:
  stg_inventory=5, stg_sales=3, inventory_current=5, all checks pass.
  A duplicate-SKU seed correctly *fails* `unique_stg_inventory_sku`
  (proves the checks bite). This is the transform path the daily runner
  uses, so the pipeline does not require dbt to be installed.
  **Label: both paths ran. dbt is the real one. transform.py is the
  no-dbt execution path for the identical SQL.**

### Orchestration without a server: EXECUTED (DAG itself: not run)

- Task logic refactored into importable callables in
  `pharmaflow/orchestration.py` (`ingest_task`, `transform_task`,
  `report_task`); `airflow/dags/pharmaflow_daily.py` now only wires them.
  **No Airflow server exists here, so the DAG is not claimed executed.
  Its callables are, via the local runner below.**
- Local runner: `python -m pharmaflow run-daily --db <file> --data-dir sample_data`
  gives ingest, transform, report all `[success]` (attempts=1),
  `Pipeline succeeded: True`; report task totals value 943.60, at-risk 295.50.
- Retry/abort evidence (test): transform pointed at an empty seed dir
  fails with `FileNotFoundError`, is attempted **3 times** (1 plus 2
  retries), then the pipeline aborts: `failed_task=transform`,
  `report` status **`skipped` with attempts=0** (downstream not run).
- **Recovery/backfill evidence (test):** run for 2026-10-22 fails at
  transform; counts after failure = **(inventory 5, sales 3,
  quarantine 0)**. Re-running the *same date* with the transform fixed
  succeeds; ingest reports `already_imported=True` for both files and
  counts after recovery are **identical: (5, 3, 0)**. M2 idempotency
  makes the re-run safe, with no duplicated inventory.

## M4: event streaming EXECUTED on the file-log broker (2026-10-22)

### File-log broker + idempotent consumer: EXECUTED (real Kafka/Redpanda: NOT run)

- `pharmaflow/streaming.py` (stdlib only): broker abstraction with
  `FileLogBroker` (durable append-only JSONL partitions plus JSON committed
  offsets, **the tested path**) and `KafkaBroker` (kafka-python-style
  adapter, guarded import, **never connected to a broker: no Docker and
  no broker in this environment**). Redpanda service added to
  `docker-compose.yml` (untested, like the rest of that file) and
  `docs/STREAMING_RUNBOOK.md` documents the real-broker bring-up
  (`rpk topic create`, produce/consume/group-describe) as **unverified**,
  with a checklist that must pass before the label changes.
- Events: `StockReceived` / `SaleRecorded` / `InventoryAdjusted`
  dataclasses; validation reuses the batch rules
  (`validate_inventory_row` / `validate_sales_row`, SKU pattern).
  Key = SKU, partition = `sha256(sku) % 4`, per-SKU ordering preserved.
- CLI executed: `stream-produce` on `sample_data/stream_events.jsonl`
  gives 4 events (all landed partition 2, offsets 0 to 3); `stream-consume
  --group reconciliation-v1` gives `Lag before: 4`, `read=4 applied=4
  skipped_dlq=0 duplicates=0`, `Lag after: 0`; resulting inventory
  MED-001 = 90 (100 minus 10 sold), MED-002 = 48 (50 minus 2 adjusted).
  A follow-up CLI pair with one poison sale (quantity_sold = -2) and one
  valid sale gives `read=2 applied=1 skipped_dlq=1`, lag back to 0.
- **Crash / redelivery evidence (test):** 4 events seeded; a consumer
  with `crash_after_applies=2` applies 2 events and raises
  `SimulatedCrashError` **before any offset commit**. Lag stays 4, all
  committed offsets stay 0, but 2 dedupe markers persist. A fresh
  consumer (new broker/store/consumer objects, same log dir and DB file)
  re-reads all 4: `duplicates=2, applied=2, dlq=0`, lag 4 to 0. Final
  inventory = exactly-once outcome: MED-001 **90** (the sale applied
  once, not twice), MED-002 **45**, exactly **1** sales row.
  A focused variant crashes after a single sale of 7 from 20 on hand.
  After restart `duplicates=2, applied=0`, stock **13**, 1 sales row.
- **Poison / DLQ evidence (test):** 5 events (valid receipt, invalid
  sale quantity, unknown event type, adjustment for unknown SKU, valid
  sale) give `applied=2, dlq=3, lag_after=0`; DLQ topic holds 3 records
  carrying the validation errors ("quantity_sold must be >= 1",
  "unknown or missing event_type", "unknown sku") plus source
  topic/partition/offset; a re-run reads 0 and does not re-DLQ.
- **Independent groups (test):** `reconciliation-v1` consuming to lag 0
  leaves `alerts-v1` at lag 4 with all-zero offsets; each group then
  sees a newly published event as lag 1 independently.
- **Bookkeeping (test):** 10 events over 3 SKUs. Same key always maps
  to the same partition; per-partition offsets are gapless from 0 and
  monotonic; end offsets sum to 10; hand-committing offset 2 on one
  partition drops group lag 10 to 8; committing a lower offset does not
  rewind; a new broker instance on the same directory sees identical
  records and offsets.
- Design note: the M4 design said poison events go to the DLQ after
  failing validation **3x**; as implemented they are dead-lettered on
  first failure (a deterministic validation failure cannot succeed on
  retry). Recorded in `docs/STREAMING_DESIGN.md`.

## M5 + M6: serving verified, benchmarks, CI/dbt, Terraform review (2026-10-22)

### FastAPI serving: EXECUTED (was: skeleton, not run)

- Installs into `.venv`: fastapi **0.161.1**, uvicorn **0.54.0**,
  httpx **0.28.1**, python-multipart **0.0.32** (multipart is required
  by FastAPI file uploads, added to `requirements.txt` and
  `requirements-dev.txt`).
- `api/app.py` rewritten as `create_app(db_path)` factory wired to
  `SqliteStore` at env `PHARMAFLOW_DB` (default `pharmaflow.db`):
  `GET /health`, `POST /imports` (multipart CSV bytes to ingest result),
  `GET /imports`, `GET /inventory`, `GET /alerts` (`?today=` pins the
  date), `GET /reconciliation`, `GET /metrics` (Prometheus text),
  `GET /data-quality`.
- **Live uvicorn run executed:** server on port 8765 with
  `PHARMAFLOW_DB=/tmp/m5.db`; curl verified `/health` (0 SKUs),
  `POST /imports` with `sample_data/inventory.csv` (rows_valid=5),
  `/inventory` (MED-001 120 at 4.50, and the rest), `/alerts?today=2026-10-22`
  (MED-002 low_stock, and the rest), `/metrics`, `/data-quality`.
- **API tests (TestClient, `tests/test_api.py`, 9 tests):** ingest a
  CSV through the API and read it back via `/inventory`; duplicate
  POST is idempotent (`already_imported=True`, inventory unchanged);
  `/metrics` contains the counters (`pharmaflow_rows_in_total 5`, and others);
  alerts reflect the sample data (MED-002/MED-005 low_stock, MED-005
  expired, MED-003 expiring_soon on 2026-10-22); reconciliation and
  data-quality endpoints verified; **a second app instance on the same
  DB file serves the same inventory** (persistence, not in-memory);
  invalid CSV gives 422.
- One real fix: FastAPI's threadpool hit
  `sqlite3.ProgrammingError: SQLite objects created in a thread`.
  `SqliteStore` now connects with `check_same_thread=False`
  (documented in code; sqlite3 threadsafety=3 on this runtime
  serialises the shared connection).

### Benchmarks: EXECUTED (`benchmarks/run_benchmarks.py` to `benchmarks/RESULTS.md`)

- Deterministic (seed 42) synthetic inventory CSVs at 1k / 10k / 50k
  rows, timed against `SqliteStore` on this machine. **Conditions are
  recorded in RESULTS.md** (Linux-7.0.0-39-generic x86_64,
  Python 3.12.3, duckdb 2.0.0, single run per size, `perf_counter`).
  Final committed run (2026-10-23 00:16 UTC):
  - Ingestion: 1k 0.231s (**4,336 rows/s**), 10k 1.451s (**6,890 rows/s**),
    50k 7.130s (**7,013 rows/s**).
  - Dedupe re-import: 0.003s / 0.028s / 0.144s (file-hash no-op).
  - Reconciliation: 0.0005s / 0.0065s / 0.0376s (about 1% discrepancies).
  - DuckDB analytics: 1.375s / 12.400s / **61.610s**. That figure was
    dominated by the row-by-row Python load into DuckDB (`_load_into_duckdb`),
    not the SQL; called out in RESULTS.md as future bulk-load work.
    **Fixed in M7 (below): 61.610s to 0.490s at 50k in the M7 run.**
  - **These are local single-machine figures, explicitly NOT
    production scale.** An earlier run the same evening gave ingestion
    6,044/5,647/6,100 rows/s. Run-to-run variance is real, and that is why
    conditions plus single-run labelling are recorded.
- Correctness at scale: `tests/test_benchmarks.py` (3 tests) asserts
  counts only (generator determinism; 1k gives 10 discrepancies; 10k gives 100).
  **No timing assertions anywhere.**

### CI: workflow updated, YAML validated / CI run itself: NOT run

- `.github/workflows/ci.yml`: `test` job now installs
  `requirements.txt` plus `requirements-dev.txt` (fastapi/duckdb included)
  before pytest plus CLI smoke; new `dbt` job: `pip install dbt-duckdb`,
  then `dbt seed/run/test` in `dbt/`.
- Validated locally with `python -c yaml.safe_load` (pyyaml in venv):
  **valid YAML**, jobs `test` (5 steps) and `dbt` (4 steps).
- The dbt job's exact commands were also re-run locally in `dbt/`:
  seed **PASS=2**, run **PASS=3**, test **PASS=8** (and again on
  2026-10-28, same counts).
- **CI itself has never run.** The workflow file exists only in the
  local checkout. A read-only GitHub check on 2026-10-28 found no
  `.github/workflows/ci.yml` and no `.github` directory on the public
  branch, consistent with the workflow having been excluded from
  pushes (the GitHub App integration lacks workflows permission).
  Do not read the above as a green CI badge.

### Terraform: reviewed, drift fixed, still UNAPPLIED/UNVALIDATED

- `infra/terraform/main.tf` reviewed against the running architecture:
  added variables `db_name` and `db_username` (default `pharmaflow`,
  matching compose), `db_engine_version` (`16`, matching
  postgres:16-alpine), `api_image`, `api_port` (8000, matching
  Dockerfile/uvicorn); `db_password` is now actually referenced by the
  (commented) DB resource sketch; added an `architecture_summary`
  output. Header now states the status plainly.
- **No terraform binary exists here, so no `fmt`, `validate`, or `plan` was
  run and nothing was applied.** No cloud account is configured.

### Tests

- **57 passed** (`python -m pytest -q` in `.venv`, Python 3.12,
  pytest 9.1.1): 45 previous (all still green) plus 9 API (M5) plus
  3 benchmark-correctness (M6).

## M7: bulk-load analytics fix (2026-10-23)

### Profile first: where the 61.610s actually went (50k rows)

- Materialising the store's Python objects from SQLite: **about 0.27s**.
- Row-by-row DuckDB INSERTs (`con.execute` per row): **about 58.9s** of the
  about 59.2s `_load_into_duckdb` load. That was the bottleneck, as suspected.
- The analytics SQL aggregations themselves: **about 0.07s**. Never the SQL.
- Rejected bulk paths, measured: `executemany` about 50.6s (per-row in
  DuckDB's Python client, no better); sqlite-scanner extension
  **unavailable offline** (DuckDB tries to download it).

### Fix: EXECUTED

- `_load_into_duckdb` now bulk-loads via DuckDB's appender
  (`Appender.append_rows`): for `SqliteStore`, raw rows stream from
  the SQLite connection in `fetchmany(10_000)` chunks (no dataclass
  materialisation); other stores chunk their read views. Analytics
  SQL and output structures are unchanged. The old loader is kept
  verbatim as `_load_into_duckdb_row_by_row` for the gate below.
- Profiling of the new load at 50k: **about 0.40s total** (raw fetch about 0.13s
  plus appender about 0.12s plus date conversion/overhead).

### Correctness gate: PASSED (`tests/test_m7.py`, 3 tests)

- Old loader vs new loader on the same dataset, full report dicts
  asserted identical (valuation totals plus per-category, every SKU's
  velocity/days-of-stock, every expiry bucket): sample data via
  SQLite **and** via the in-memory store, plus a generated 5,000-row
  dataset (seed 42 plus 500 deterministic sales over a 3-day window).

### Re-benchmark: EXECUTED (`benchmarks/RESULTS.md` keeps both runs)

- Same script/seed/conditions format; M6 table preserved as "before"
  (2026-10-23 00:16:57Z, commit 369a432), M7 run labelled "after"
  (2026-10-23). DuckDB analytics: 1k 1.375s to 0.178s, 10k 12.400s to
  0.136s, **50k 61.610s to 0.490s (125.7x faster)**. Target under 10s met.
  (Small-size timings are single-run noisy, as documented.)
- **Reproduction (2026-10-28 audit):** the same script and seed
  measured 50k analytics at **0.868s (71.0x faster than M6)** and 50k
  ingestion at **4,481 rows/s**. The M7 exact figures did not
  reproduce. Quote the improvement as 50k analytics falling from
  about 62s to under 1s, and 50k ingestion at about 4,500 to 7,000
  rows/s across the two runs. Full tables and conditions for all
  three runs are in `benchmarks/RESULTS.md`.
- **Tests: 60 passed** (57 previous, all still green, plus 3 M7 gate).

## M8: streaming + pipeline observability in Prometheus text (2026-10-26)

### What was built: EXECUTED

- `pharmaflow/observability.py` (new, stdlib only): `snapshot_streaming`
  reads lag straight from the broker's own bookkeeping (per-partition
  end offset minus committed offset, per group) and the DLQ count from
  the DLQ topic's own size. There is no second counter that can drift from the
  broker. `render_streaming_prometheus` emits `pharmaflow_stream_lag_records`,
  `pharmaflow_stream_partition_lag_records`, and
  `pharmaflow_stream_dlq_records` gauges with Prometheus-escaped labels.
  `render_pipeline_prometheus` renders a `PipelineResult` (M3) as
  `pharmaflow_pipeline_succeeded`, per-task success, and per-task
  attempts gauges; a skipped task renders success 0, never green.
- CLI: `python -m pharmaflow stream-metrics --log-dir <dir> --group <g>`
  (repeatable) prints the streaming gauges.
- API: `GET /metrics` gains the streaming gauges when a broker is
  configured (`create_app(..., stream_log_dir, stream_groups)` args, or
  `PHARMAFLOW_STREAM_LOG_DIR` plus `PHARMAFLOW_STREAM_GROUPS` env vars).
  Gauges appear only when the log directory already exists, so an
  unconfigured app returns exactly its previous output and a GET never
  creates broker files.
- Docs: `docs/OBSERVABILITY.md` documents every metric, its source of
  truth, and the honest limits (ingestion counters are per-process;
  pipeline runs are not persisted, so no "last run" gauge is served;
  Prometheus/Grafana remain compose declarations, no scraper run).
  Note: that parenthetical about pipeline runs was true in M8 and
  was superseded by M9 below, which persists runs.

### Evidence: EXECUTED (`tests/test_m8.py`, 7 tests)

- Scenario, hand-checkable: 4 sample events plus 1 poison sale
  (quantity -2) produced; `reconciliation-v1` consumes all 5
  (applied 4, DLQ 1, lag 0); `alerts-v1` never consumes (lag 5);
  DLQ count 1; per-partition gauges sum to the group total (5).
- Pipeline render on a failed run (ingest success / transform failed
  after 3 attempts / report skipped): succeeded 0, transform success 0
  with 3 attempts, skipped report success 0.
- CLI `stream-metrics` output and both API cases (configured:
  gauges present; unconfigured: no stream gauges) asserted.
- Live check beyond the tests: `run_daily` on the sample data
  succeeded and its real `PipelineResult` rendered all three tasks at
  success 1, attempts 1.
- **Tests: 67 passed** (60 previous, all still green, plus 7 M8).

### Still NOT done (unchanged, stated plainly)

- No Prometheus server, scraper, dashboard, or alert rule has been run
  (no Docker here); the exposition format is what a scraper would
  read, not a verified scrape. Pipeline runs *are* now persisted
  (M9 below); runs executed under Airflow are not recorded, and the
  Postgres store does not persist runs.

## M9: durable pipeline-run history (2026-10-28)

### What was built: EXECUTED

- Schema version **1 to 2**: `pipeline_runs` table added
  (`id`, `logical_date`, `succeeded`, `failed_task`, `recorded_at`,
  `result_json`). Migration is additive: `CREATE TABLE IF NOT EXISTS`
  plus a version bump in `_init_schema`; no existing table or row is
  altered. A hand-built v1 database (frozen v1 schema plus one inventory
  row) opens as v2 with its row intact, then records runs normally.
- `run_daily(..., persist=True)` (the default) appends the completed
  result, success **or** failure, to `pipeline_runs` in the same
  database and sets `result.run_id`; `persist=False` keeps the old
  in-memory-only behaviour. Every run appends, including re-runs of
  the same logical date; ingest idempotency, not history overwriting,
  is what prevents duplicate inventory. `PipelineResult.to_dict()` and
  `from_dict()` round-trip the full outcome list (results, errors,
  attempts, skipped tasks).
- Store API on `SqliteStore`: `record_pipeline_run` (returns the row
  id), `latest_pipeline_run`, `list_pipeline_runs(limit)` newest-first
  (clamped 1 to 100), `count_pipeline_runs`. A recording failure raises
  rather than silently losing the run record.
- API (version 0.4.0): `GET /pipeline-runs` (newest first, `?limit=`,
  clamped 1 to 100), `GET /pipeline-runs/latest` (404 when no run
  exists), and `/metrics` renders the last stored run's pipeline
  gauges labelled with its `logical_date`, plus
  `pharmaflow_pipeline_runs_total`. No stored run means no pipeline
  gauges, as before. The unlabeled M8 render is unchanged.
- CLI: `pipeline-runs --db <file> [--latest] [--limit N] [--json]`;
  `run-daily` prints `Recorded as pipeline run #N (logical date ...)`.
- Docs: `docs/OBSERVABILITY.md` updated (new metrics/endpoints,
  migration note, revised limits).

### Evidence: EXECUTED (`tests/test_m9.py`, 9 tests)

- Successful run persists and rebuilds identically after reopen
  (run id 1, outcomes ingest/transform/report, totals 943.60/295.50
  via the run itself in the live CLI check below).
- Failed run persists: succeeded false, `failed_task=transform`,
  report skipped with 0 attempts.
- Failed-then-successful re-run of the same date appends rows 1 and
  2; latest is row 2; inventory stays 5 SKUs.
- `persist=False` records nothing; v1 migration test passes;
  serialisation round-trip and labelled Prometheus render asserted.
- API: empty history gives `[]` plus 404 plus no pipeline gauges; after a run,
  `/pipeline-runs/latest` returns the run and `/metrics` carries the
  labelled gauges and `runs_total 1`. CLI `pipeline-runs` (human and
  `--json`) asserted.
- Live check beyond the tests: `run-daily` CLI on a fresh DB printed
  `Recorded as pipeline run #1`; `pipeline-runs` listed it; a real
  uvicorn server served `/pipeline-runs/latest` (200, full outcomes)
  and `/metrics` (labelled pipeline gauges, `runs_total 1`).
- **Tests: 76 passed** (67 previous, all still green, plus 9 M9).

### Still NOT done (stated plainly)

- Runs executed under Airflow are not recorded: the DAG wires the
  individual task callables, not `run_daily`, and the DAG itself has
  never run (no Airflow server). Only local `run-daily` executions
  are persisted.
- `PostgresStore` does not persist runs (its schema stays at version
  1; the path is code-only and unverified in any case).

## M10: durable ingestion counters (2026-10-30)

### What was built: EXECUTED

- `pharmaflow/metrics.py`: `Metrics.from_imports(imports,
  files_already_imported)` builds the six counters from recorded
  import summaries, and `durable_metrics(store)` derives them at read
  time from any store's `list_imports()` plus the count of
  `import_skipped_duplicate_file` audit entries. No new table or
  migration: the M2 imports table and audit table already held
  everything. Each distinct file is counted once, at its first
  import; a duplicate-file re-import adds to
  `files_already_imported` only, never to `rows_in` again. The four
  row counters plus `imports_total` are exactly the data-quality
  report totals, by construction.
- `GET /metrics` (API version 0.5.0) and the CLI `ingest` metrics
  print now serve the durable counters instead of the per-process
  `store.metrics`. The session counters are kept — ingestion still
  increments them, and the foundation tests still assert them — but
  nothing user-facing reads them anymore. The documented M5/M8
  limitation ("a fresh API process starts counters at zero") is
  closed by this milestone.
- Docs: `docs/OBSERVABILITY.md` updated (table row, new M10 section,
  revised limits).

### Evidence: EXECUTED (`tests/test_m10.py`, 6 tests)

- `from_imports` sums verified against hand-built import records
  (15/10/4/1, imports_total 3, skips 2).
- Durable counters equal the DQ report totals on the three sample
  files (rows_in 15, valid 11, quarantined 3, duplicates_skipped 1,
  imports_total 3).
- Duplicate re-import: durable rows_in stays 5,
  files_already_imported 1; session rows_in 10 (difference asserted
  explicitly, not hidden).
- Cross-restart: ingest into a `SqliteStore`, close, reopen a new
  instance on the same file — session counters 0, durable counters
  identical (12/8/3/1, imports 2, skips 1).
- API: second app instance on the same DB serves byte-identical
  `/metrics`; duplicate POST on the new process leaves rows_in 5,
  raises files_already_imported to 1.
- CLI: two separate processes ingesting the same file into the same
  DB print rows_in_total 5 both times, files_already_imported 0 then 1.
- Live check beyond the tests: real uvicorn server on port 8767,
  `POST /imports` (rows_valid 5), server killed and restarted on the
  same DB — `/metrics` still rows_in 5 / imports_total 1, inventory
  intact (MED-001 120); duplicate POST on the restarted server
  returns already_imported=true and files_already_imported 1.
- **Tests: 82 passed** (76 previous, all still green, plus 6 M10).

### Still NOT done (stated plainly)

- The durable counters describe recorded imports only. Streaming
  events consumed into inventory (M4) do not change them, and neither
  do pipeline runs; those have their own gauges. **Superseded in
  part by M11 below:** streaming consumption now has its own durable
  history and gauges; the ingestion counters themselves still only
  describe batch imports.
- The Postgres store does not persist imports (code-only path), so
  durable counters are a SQLite/in-memory-store feature until the
  Postgres path is executed against a real server.

## M11: durable stream-consumption history (2026-11-02)

### What was built: EXECUTED

- Schema version **2 to 3**: `stream_consumption_runs` table added
  (`id`, `group_name`, `topic`, `records_read`, `applied`,
  `duplicates`, `dlq`, `lag_before`, `lag_after`, `recorded_at`).
  Migration is additive: `CREATE TABLE IF NOT EXISTS` plus a version
  bump in `_init_schema`; no existing table or row is altered. A
  hand-built v2 database (frozen v2 schema plus one inventory row)
  opens as v3 with its row intact, then records consumption normally.
- `consume_once` (the CLI helper) records the finished
  `ConsumeResult` on the store when the run *completes* and sets
  `result.record_id`; `record=False` keeps the old consume-only
  behaviour, and stores without `record_stream_consumption` (the
  in-memory store) are left alone. A run interrupted mid-consume
  (including the crash-simulation hook) records nothing.
- Store API on `SqliteStore`: `record_stream_consumption` (returns
  the run id), `latest_stream_consumption(group)`,
  `list_stream_consumption(group, limit)` newest-first (clamped 1
  to 100), `count_stream_consumption(group)`,
  `stream_consumption_totals(group)`, and
  `stream_consumption_totals_by_group()` (one GROUP BY query, so
  groups that only appear in runs older than any listing limit are
  still included in `/metrics`). A recording failure raises rather
  than silently losing the run record.
- `pharmaflow/observability.py`: `render_stream_consumption_prometheus`
  renders per-group `pharmaflow_stream_consumption_runs_total`,
  `pharmaflow_stream_consumed_read_total`,
  `pharmaflow_stream_consumed_applied_total`,
  `pharmaflow_stream_consumed_duplicates_total`, and
  `pharmaflow_stream_consumed_dlq_total` gauges; an empty mapping
  renders nothing.
- API (version 0.6.0): `GET /stream-consumption` (newest first,
  `?group=`, `?limit=`, clamped 1 to 100), `GET
  /stream-consumption/latest` (404 when no run exists, `?group=`
  supported), and `/metrics` renders the per-group consumption
  gauges when any run is recorded. No recorded run means no
  consumption gauges, as before.
- CLI: `stream-consume` now records via `consume_once` and prints
  `Recorded as stream consumption #N (group ...)`; new
  `stream-consumption --db <file> [--group G] [--latest] [--limit N] [--json]`.
- Docs: `docs/OBSERVABILITY.md` updated (new metrics table rows, new
  M11 section, revised limits); README updated (endpoints, M11
  section, layout test count).

### Evidence: EXECUTED (`tests/test_m11.py`, 9 tests)

- `consume_once` records run #1 (4/4/0/0, lag 4 to 0) and a fresh
  store instance on the same file sees it; schema version 3.
- Second consume (no-op catch-up, read 0) appends run #2; totals sum
  (applied 4, runs 2).
- Crash run is not recorded: consumer with `crash_after_applies=2`
  raises after applying 2 events (MED-001 at 100, sale not yet
  applied), history stays empty; recovery `consume_once` records
  run #1 with duplicates=2, applied=2, lag 0.
- `record=False` records nothing; v2 migration test passes.
- Two groups: the second group reads the same 4 events but the
  dedupe table is per-store, not per-group (M4 design: exactly-once
  application regardless of group), so its run records applied 0,
  duplicates 4. Group filtering and per-group totals asserted.
- Prometheus render asserted (both groups, all five gauges; empty
  mapping renders nothing).
- CLI: `stream-produce` + `stream-consume` prints the record line;
  `stream-consumption --json` and `--latest` asserted; unknown group
  prints "No stream consumption runs recorded."
- API: empty history gives `[]` plus 404 plus no consumption gauges;
  after a recorded run, both endpoints serve it and `/metrics`
  carries all five gauges; a second app instance on the same DB
  serves the same history and gauges.
- Live check beyond the tests: real CLI produce (4 events) →
  consume printed `Recorded as stream consumption #1`; a fresh CLI
  process listed it as JSON; a real uvicorn server served
  `/stream-consumption`, `/stream-consumption/latest`, and `/metrics`
  with all five consumption gauges for `reconciliation-v1`.
- **Tests: 91 passed** (82 previous, all still green, plus 9 M11).
  The M9 tests and the SQLite-store schema test that asserted
  `schema_version == 2` were updated to 3 (the current version);
  no behaviour changed, only the version constant.

### Still NOT done (stated plainly)

- Consumption history records completed runs only. A run
  interrupted mid-consume contributes nothing, and consumption under
  the real Kafka/Redpanda adapter (unverified, no broker here) is not
  recorded by this mechanism.
- The Postgres store does not persist consumption runs (its schema
  stays at version 1; the path is code-only and unverified in any
  case).
- Live broker lag/DLQ gauges (M8) remain the source of truth for
  what is waiting right now; the M11 gauges answer what completed
  runs have consumed so far.
- Dead letters themselves were recorded only in the broker DLQ topic
  until M12 below; a poison event's errors and source coordinates
  were not queryable from the operational store. **Superseded by M12.**

## M12: durable dead-letter history (2026-11-04)

### What was built: EXECUTED

- Schema version **3 to 4**: `dead_letters` table added
  (`id`, `group_name`, `event_id`, `topic`, `partition`, `offset`,
  `errors_json`, `recorded_at`). Migration is additive:
  `CREATE TABLE IF NOT EXISTS` plus a version bump in
  `_init_schema`; no existing table or row is altered. A hand-built
  v3 database (frozen v3 schema plus one inventory row) opens as v4
  with its row intact, then records dead letters normally.
- `streaming.DeadLetter` dataclass: the same payload the broker's
  DLQ topic carries (errors plus source topic/partition/offset),
  plus the consumer group that dead-lettered it. `ConsumeResult`
  now collects every poison event the run dead-lettered in
  `dead_letters` (in consume order) and, once `consume_once` has
  persisted them, their store row ids in `dead_letter_ids`. The
  broker DLQ write still happens during the run, unchanged (M4
  behaviour); only the store write waits for completion.
- `consume_once` records each dead letter on the store when the run
  *completes* and sets `result.dead_letter_ids`; `record=False`
  keeps the old consume-only behaviour (the in-memory list is still
  populated; only the durable recording is skipped), and stores
  without `record_dead_letter` are left alone. A run interrupted
  mid-consume (including the crash-simulation hook) records nothing.
- Store API on `SqliteStore`: `record_dead_letter` (returns the
  record id), `latest_dead_letter(group)`,
  `list_dead_letters(group, limit)` newest-first (clamped 1 to 100),
  `count_dead_letters(group)`, and `dead_letter_totals_by_group()`
  (one GROUP BY query, so groups that only appear in rows older
  than any listing limit are still included in `/metrics`). A
  recording failure raises rather than silently losing the record.
- `pharmaflow/observability.py`: `render_dead_letters_prometheus`
  renders per-group `pharmaflow_dead_letters_total` gauges; an
  empty mapping renders nothing.
- API (version 0.7.0): `GET /dead-letters` (newest first,
  `?group=`, `?limit=`, clamped 1 to 100), `GET
  /dead-letters/latest` (404 when no dead letter exists, `?group=`
  supported), and `/metrics` renders the per-group dead-letter
  totals when any dead letter is recorded. No recorded dead letter
  means no dead-letter gauge, as before.
- CLI: `stream-consume` now prints
  `Recorded N dead letter(s) (group ...)` when the completed run
  dead-lettered any; new `dead-letters --db <file> [--group G]
  [--latest] [--limit N] [--json]`.
- Docs: `docs/OBSERVABILITY.md` updated (new metrics table row,
  new M12 section, revised limits); README updated (endpoints, M12
  section, test count).

### Evidence: EXECUTED (`tests/test_m12.py`, 10 tests)

- `consume_once` records dead letters #1 and #2 for a 4-event run
  (2 valid applied, 1 poison sale with quantity -2, 1 unknown
  event type), with errors and source coordinates asserted on both
  the in-memory `DeadLetter` objects and the stored rows; schema
  version 4; the broker DLQ topic holds 2 records (M4 behaviour
  preserved).
- Second group re-reads the same 4 events: valid ones are
  duplicates, poison ones are re-dead-lettered under the second
  group's name (rows #3 and #4); per-group totals {2, 2}.
- Crash run records nothing: poison dead-lettered to the broker
  before the crash, history stays empty; recovery `consume_once`
  records run #1 with duplicates=1, applied=1, dlq=1 and dead
  letter #1; MED-001 ends at 90.
- `record=False` records nothing (consumption or dead letters)
  while the in-memory `dead_letters` list is still populated.
- v3 migration test passes; malformed event with no event id is
  recorded with `event_id` empty and the unknown-type error.
- Store API: group filtering, latest per group, limit clamping
  (0 behaves as 1, 500 as 100), per-group totals.
- Prometheus render asserted (both groups; empty mapping renders
  nothing).
- CLI: `stream-produce` + `stream-consume` prints the dead-letter
  record line; `dead-letters --json` and `--latest` asserted;
  unknown group prints "No dead letters recorded."
- API: empty history gives `[]` plus 404 plus no dead-letter
  gauge; after a recorded run, both endpoints serve the rows and
  `/metrics` carries `pharmaflow_dead_letters_total{group=...} 2`;
  a second app instance on the same DB serves the same history and
  gauge.
- Live check beyond the tests: real CLI produce (4 events, 2
  poison) → consume printed `Recorded as stream consumption #1`
  and `Recorded 2 dead letter(s)`; a fresh CLI process listed both
  as JSON and `--latest` showed #2; a real uvicorn server served
  `/dead-letters`, `/dead-letters/latest`, and `/metrics` with
  `pharmaflow_dead_letters_total{group="reconciliation-v1"} 2`.
- **Tests: 101 passed** (91 previous, all still green, plus 10
  M12). The M9/M11 tests and the SQLite-store schema test that
  asserted `schema_version == 3` were updated to 4 (the current
  version); no behaviour changed, only the version constant.

### Still NOT done (stated plainly)

- Dead-letter history records completed runs only. A poison event
  dead-lettered by a crash-interrupted run lives in the broker DLQ
  topic only, and a poison event re-read after a crash is recorded
  once per completed run that dead-lettered it (the same per-run
  semantics as the consumption history's duplicates column).
- **Superseded by M13 below:** there is now a replay/reprocess
  path — a recorded dead letter can be corrected and re-published
  with its original event id.
- The Postgres store does not persist dead letters (its schema
  stays at version 1; the path is code-only and unverified in any
  case).

## M13: dead-letter replay (2026-11-06)

### What was built: EXECUTED

- Schema version **4 to 5**: `dead_letter_replays` table added
  (`id`, `dead_letter_id`, `group_name`, `event_id`, `topic`,
  `partition`, `offset`, `corrected_json`, `replayed_at`).
  Migration is additive: `CREATE TABLE IF NOT EXISTS` plus a
  version bump in `_init_schema`; no existing table or row is
  altered. A hand-built v4 database (frozen v4 schema plus one
  inventory row) opens as v5 with its row intact, then records
  dead letters and replays normally.
- `streaming.DeadLetterReplay` dataclass plus
  `replay_dead_letter(log_dir, db_path, record_id, corrections=None,
  group=None)`: reads the original record back from the broker at
  the dead letter's source coordinates (and refuses when the record
  at those coordinates carries a different event id, or is absent
  entirely), overlays the caller's field corrections, validates the
  result through the same `parse_event` rules the consumer applies,
  and re-publishes it to the original topic via
  `EventProducer.publish` (validated publish path). The event id is
  immutable — a correction changing it is rejected, because dedupe
  is keyed on it — except when the original record carried none, in
  which case the corrections must supply one. Omitting corrections
  re-publishes the original payload unchanged, which is the right
  fix for a state failure at apply time (a sale for a SKU that did
  not exist yet) rather than a malformed payload. A payload that
  still fails validation raises `EventValidationError` and records
  nothing; the dead letter stays replayable. The replay is appended
  to `dead_letter_replays` and its row id is set on
  `replay.replay_id`. A recording failure raises rather than
  silently losing the record.
- The replay never applies an event directly: the corrected event
  flows through the normal consumer path, so the outcome (applied /
  duplicate / dead-lettered again) is decided by the next
  `stream-consume` run and shows up in its consumption history.
  Replaying the same dead letter twice appends two replay rows;
  the consumer's event-id dedupe makes the second copy a no-op.
- Store API on `SqliteStore`: `get_dead_letter(record_id)`,
  `record_dead_letter_replay` (returns the replay id),
  `latest_dead_letter_replay(dead_letter_id, group)`,
  `list_dead_letter_replays(dead_letter_id, group, limit)`
  newest-first (clamped 1 to 100),
  `count_dead_letter_replays(group)`, and
  `dead_letter_replay_totals_by_group()` (one GROUP BY query, so
  groups that only appear in rows older than any listing limit are
  still included in `/metrics`).
- `pharmaflow/observability.py`: `render_dead_letter_replays_prometheus`
  renders per-group `pharmaflow_dead_letter_replays_total` gauges;
  an empty mapping renders nothing. The gauge counts re-publishes,
  not applications — that distinction is stated in the docstring.
- API (version 0.8.0): `POST /dead-letters/{record_id}/replay`
  (201; body `{"corrections": {...}}`, empty means re-publish
  unchanged; 404 unknown id, 422 still-invalid corrections, 400
  unproceedable replay, 503 when no broker log directory is
  configured via `PHARMAFLOW_STREAM_LOG_DIR`), `GET
  /dead-letter-replays` (newest first, `?dead_letter_id=`,
  `?group=`, `?limit=`, clamped 1 to 100), `GET
  /dead-letter-replays/latest` (404 when no replay exists), and
  `/metrics` renders the per-group replay totals when any replay
  is recorded. No recorded replay means no replay gauge, as before.
- CLI: `dead-letter-replay --db <file> --log-dir <dir> --id N
  [--corrections '{"field": value}'] [--group G]` (exit 2 on bad
  JSON, unknown id, or still-invalid corrections) and
  `dead-letter-replays --db <file> [--dead-letter-id N] [--group G]
  [--latest] [--limit N] [--json]`.
- Docs: `docs/OBSERVABILITY.md` updated (new metrics table row,
  new M13 section, revised limits); README updated (endpoints, M13
  section, test count).

### Evidence: EXECUTED (`tests/test_m13.py`, 13 tests)

- Corrected sale (quantity -2 to 5) replays as replay #1 at the
  next broker offset; the next consume applies it (MED-001
  100 to 95); the dead letter stays in history and the replay row
  carries the corrected payload plus broker coordinates.
- Replay without corrections of a parse-failing payload raises
  `EventValidationError` and publishes/records nothing.
- Replay without corrections of a state-failure event (sale for
  unknown SKU) succeeds once the SKU exists (MED-009: 50 stocked,
  then 43 after the replayed sale of 7).
- Double replay: two replay rows, next consume applies 1 and
  counts 1 duplicate (MED-001 ends at 95, not 90).
- Unknown id raises `ValueError` and publishes nothing; a
  correction changing `event_id` is rejected; a missing broker
  record (wrong log dir) is refused.
- A malformed event with no event id cannot replay without one,
  then replays with a full corrected event (MED-001 ends at 3).
- v4 migration test passes; store API filtering/limit-clamping
  and per-group totals asserted; Prometheus render asserted (both
  groups; empty mapping renders nothing).
- CLI: `stream-produce` + `stream-consume` + `dead-letter-replay
  --corrections` + second consume asserted end to end;
  `dead-letter-replays --json` and `--latest` asserted; bad JSON
  and unknown id exit 2 and record nothing.
- API: empty history gives `[]` plus 404 plus no replay gauge;
  unknown id 404, still-invalid corrections 422, re-publish
  unchanged 422; a good replay returns 201 and `/metrics` carries
  `pharmaflow_dead_letter_replays_total{group="reconciliation-v1"} 1`;
  a second app instance on the same DB serves the same history and
  gauge; an app without a broker log dir returns 503 naming
  `PHARMAFLOW_STREAM_LOG_DIR`.
- Live check beyond the tests: real CLI produce (2 events) →
  consume (applied 1, dlq 1) → `dead-letter-replay
  --corrections '{"quantity_sold": 5}'` printed replay #1 at
  partition 2 offset 2 → consume (applied 1, MED-001 95) →
  `dead-letter-replays --json` and `--latest` listed it; a real
  uvicorn server served `/dead-letter-replays`,
  `/dead-letter-replays/latest`, and `/metrics` with
  `pharmaflow_dead_letter_replays_total{group="reconciliation-v1"} 1`,
  then a curl POST replay returned 201 (replay #2, offset 3) and
  the gauge moved to 2, and a POST for id 99 returned 404.
- **Tests: 114 passed** (101 previous, all still green, plus 13
  M13). The M9/M11/M12 tests and the SQLite-store schema test that
  asserted `schema_version == 4` were updated to 5 (the current
  version); no behaviour changed, only the version constant.

### Still NOT done (stated plainly)

- A replayed event that still fails at apply time is
  dead-lettered again by the next consume run as a *new* dead
  letter row; there is no automatic link from the new dead letter
  back to the replay that produced it (the event id is the same,
  so the two rows are correlatable by id, not by a foreign key).
  **Superseded by M14 below:** the outcome row links the new dead
  letter to the replay that produced it.
- Replays are recorded only when `replay_dead_letter` is used
  (CLI/API); a corrected event published by hand through
  `stream-produce` is a normal event, not a replay, and is not
  linked to any dead letter.
- The Postgres store does not persist replays (its schema stays
  at version 1; the path is code-only and unverified in any case).

## M14: replay outcome linkage (2026-11-09)

### What was built: EXECUTED

- Schema version **5 to 6**: `dead_letter_replay_outcomes` table
  added (`id`, `replay_id`, `dead_letter_id`, `group_name`,
  `event_id`, `outcome`, `new_dead_letter_id`, `consumption_run_id`,
  `recorded_at`, plus `UNIQUE (replay_id, group_name)`). Migration
  is additive: `CREATE TABLE IF NOT EXISTS` plus a version bump in
  `_init_schema`; no existing table or row is altered. A hand-built
  v5 database (frozen v5 schema plus one inventory row) opens as v6
  with its row intact, then records replays and outcomes normally.
- `streaming.EventOutcome` (one record's disposition in a consume
  run: applied / duplicate / dead_lettered, with source
  topic/partition/offset) is now collected on `ConsumeResult`
  (`event_outcomes`, in consume order) by
  `StreamingConsumer.consume_until_caught_up`; `consume_once`
  links each processed record to the recorded replay sitting at
  its broker coordinates for the run's group, and records one
  outcome row per unresolved replay. The link key is the broker
  coordinates, not the event id: coordinates identify the
  re-published record even when the run could not recover its event
  id. Only the replay's own group gets an outcome — another group
  consuming the same topic sees the replayed event as its own
  business (usually a duplicate, since the dedupe table is
  per-store, M11), not as the replay's fate. A crash-interrupted
  run records nothing (same completion rule as M11/M12); an event
  applied pre-crash and redelivered afterwards is recorded as a
  duplicate by the recovery run, because the outcome describes
  what the completed run did.
- `streaming.ReplayOutcome` dataclass plus the store API on
  `SqliteStore`: `record_replay_outcome` (returns the outcome id;
  a second recording for the same (replay, group) raises on the
  UNIQUE constraint instead of overwriting), `get_replay_outcome`
  (None means pending, not failed),
  `find_unresolved_replay_at_coordinates` (the lookup
  `consume_once` uses), `latest_replay_outcome`,
  `list_replay_outcomes` (filters `replay_id`/`group`/`outcome`,
  newest-first, clamped 1 to 100), `count_replay_outcomes`, and
  `replay_outcome_totals_by_group()` (one GROUP BY query). Also
  `get_dead_letter_replay(replay_id)` for the single-replay
  endpoint. A recording failure raises rather than silently losing
  the record.
- `pharmaflow/observability.py`:
  `render_replay_outcomes_prometheus` renders per-group,
  per-outcome `pharmaflow_dead_letter_replay_outcomes_total`
  gauges; an empty mapping renders nothing. A replay with no
  outcome row (not consumed yet) contributes to no count.
- API (version 0.9.0): `GET /replay-outcomes` (newest first,
  `?replay_id=`, `?group=`, `?outcome=`, limit clamped 1 to 100),
  `GET /replay-outcomes/latest` (404 when no outcome exists),
  `GET /dead-letter-replays/{replay_id}` (the replay with its
  outcomes embedded; empty list while pending; 404 unknown id),
  and `/metrics` renders the per-group, per-outcome totals when any
  outcome is recorded. No recorded outcome means no outcome gauge,
  as before.
- CLI: `stream-consume` now prints
  `Recorded N replay outcome(s) (group ...)` when the completed run
  linked any; new `replay-outcomes --db <file> [--replay-id N]
  [--group G] [--outcome O] [--latest] [--limit N] [--json]`.
- Docs: `docs/OBSERVABILITY.md` updated (new metrics table row,
  new M14 section, revised limits); README updated (endpoints, M14
  section, test count).

### Evidence: EXECUTED (`tests/test_m14.py`, 12 tests)

- Corrected sale replay applies on the next consume: outcome #1
  (replay 1, dead letter 1, event evt-poison-1, applied,
  new_dead_letter_id None, consumption_run_id 2); MED-001 100 to
  95. The per-record outcomes on the result itself are asserted
  (applied evt-1, dead-lettered evt-poison-1, partition 2,
  offsets 0 and 1).
- Double replay: two outcome rows, replay #1 applied and replay #2
  duplicate, same consumption run; MED-001 ends at 95, not 90.
- Dead-lettered again: a state-failure replay (sale for unknown
  SKU, replayed unchanged) is dead-lettered again as new dead
  letter #2; the outcome carries new_dead_letter_id 2 and the new
  dead letter's event id and errors; stocking the SKU and replaying
  dead letter #2 then applies (MED-009 50 to 43) with a second
  outcome row (applied).
- Pending: a recorded replay with no consume yet has no outcome
  rows (`get_replay_outcome` None, list empty, totals empty).
- Crash run records nothing: consumer with `crash_after_applies=1`
  applies the replayed event then raises; history stays empty;
  recovery `consume_once` records the outcome as duplicate
  (consumption run #2), MED-001 stays 95.
- Outcome scoped to the replay's group: another group consuming
  first applies the event but records no outcome; the replay's own
  group then sees it as a duplicate and records exactly that.
- v5 migration test passes; store API filtering/limit-clamping
  and per-group, per-outcome totals asserted; a second outcome for
  the same (replay, group) raises `sqlite3.IntegrityError`.
  Prometheus render asserted (all three outcomes across two
  groups; empty mapping renders nothing).
- CLI: `stream-produce` + `stream-consume` + `dead-letter-replay`
  + second consume asserted end to end (prints the replay-outcome
  record line); `replay-outcomes --json` and `--latest` asserted;
  outcome filter and unknown replay id print "No replay outcomes
  recorded."
- API: empty history gives `[]` plus 404 plus no outcome gauge
  plus 404 for the single-replay endpoint; after a replay the
  single endpoint shows outcomes `[]` (pending); after the consume
  it shows the applied outcome, `/replay-outcomes` serves it, and
  `/metrics` carries
  `pharmaflow_dead_letter_replay_outcomes_total{group="reconciliation-v1",outcome="applied"} 1`;
  a second app instance on the same DB serves the same history and
  gauge.
- Live check beyond the tests: real CLI produce (2 events) →
  consume (applied 1, dlq 1) → `dead-letter-replay
  --corrections '{"quantity_sold": 5}'` (replay #1, offset 2) →
  consume (applied 1, `Recorded 1 replay outcome(s)`) →
  `replay-outcomes --json` and `--latest` listed outcome #1
  (applied, consumption_run_id 2); a real uvicorn server served
  `/replay-outcomes`, `/dead-letter-replays/1` (with the outcome
  embedded), and `/metrics` with the outcome gauge, and
  `/dead-letter-replays/99` returned 404.
- **Tests: 126 passed** (114 previous, all still green, plus 12
  M14). The M9/M11/M12/M13 tests and the SQLite-store schema test
  that asserted `schema_version == 5` were updated to 6 (the
  current version); no behaviour changed, only the version
  constant.

### Still NOT done (stated plainly)

- An outcome describes what the replay's group's next *completed*
  consume run did. A replayed event applied by a different group
  first (per-store dedupe, M11) is recorded as a duplicate for the
  replay's own group; the applying group's run is visible in its
  own consumption history, not in the outcome row.
- Outcomes are recorded only for replays made through
  `replay_dead_letter` (CLI/API); a corrected event published by
  hand through `stream-produce` is a normal event, not a replay.
- The Postgres store does not persist outcomes (its schema stays
  at version 1; the path is code-only and unverified in any case).

## M15: outcome status on the replay listing (2026-11-11)

### What was built: EXECUTED

- No schema change (still version 6): the status is derived at
  read time from the M14 `dead_letter_replay_outcomes` table, so
  no migration was needed and no existing row is altered.
- Store API on `SqliteStore`: `latest_outcomes_for_replays(replays)`
  returns `{replay_id: StoredReplayOutcome | None}` for a whole
  listing in **one query** (`WHERE replay_id IN (...) ORDER BY id
  DESC`, first row per (replay_id, group) wins), keyed to each
  replay's own group. A replay with no outcome row for its group
  maps to `None` (pending, not failed); an outcome recorded for a
  different group never leaks into a replay's status; empty input
  returns `{}` without querying.
- API (version 0.10.0): every replay response now carries
  `outcome` — the latest outcome for the replay's own group
  (`applied` / `duplicate` / `dead_lettered`), or `"pending"`.
  That covers `GET /dead-letter-replays`, `GET
  /dead-letter-replays/latest`, `GET /dead-letter-replays/{id}`
  (the scalar sits alongside the embedded `outcomes` list), and
  the `POST /dead-letters/{id}/replay` response (always
  `"pending"` — the replay has just been published). The listing
  additionally accepts `?outcome=` to filter to one status
  (`pending` included); an unknown status is a 422 naming the
  allowed values. Filtering happens after enrichment, so it sees
  the same statuses the rows carry.
- CLI: `dead-letter-replays` prints `outcome=<status>` on every
  human-readable line and includes `"outcome"` in `--json`
  output (including `--latest`); new `--outcome` flag with
  choices `pending` / `applied` / `duplicate` /
  `dead_lettered` (an unknown value is rejected by argparse,
  exit 2). A filter matching nothing prints the existing "No
  dead-letter replays recorded." line.
- Docs: `docs/OBSERVABILITY.md` updated (title, new M15 section);
  README updated (endpoints, M15 section, test count — including
  correcting a stale "101 tests" figure in the status table to the
  current count).

### Evidence: EXECUTED (`tests/test_m15.py`, 10 tests)

- Store: empty input returns `{}`; a pending replay maps to
  `None`; after the next consume the same lookup returns the
  applied outcome with its consumption run id; double replay
  gives applied + duplicate; a replay dead-lettered again gives
  `dead_lettered` with `new_dead_letter_id` 2; an outcome recorded
  by hand for another group does not leak (status stays `None`
  until the replay's own group consumes, then `applied`).
- API: POST replay returns `"outcome": "pending"`; the listing,
  latest, and single endpoints all show `pending`, then `applied`
  after the consume; the single endpoint's scalar agrees with its
  embedded outcomes list; `?outcome=applied` / `pending` return
  exactly the matching rows (newest first), `duplicate` /
  `dead_lettered` return `[]` when none match, and an unknown
  status is 422; a second app instance on the same DB serves the
  same status.
- CLI: human output carries `outcome=pending` then
  `outcome=applied`; `--json` and `--latest --json` carry the
  field; `--outcome applied` / `pending` return exactly the
  matching rows; `--outcome duplicate` prints the no-rows line;
  an unknown `--outcome` value exits 2.
- Live check beyond the tests: real CLI produce (2 events) →
  consume (applied 1, dlq 1) → `dead-letter-replay
  --corrections '{"quantity_sold": 5}'` → listing shows
  `outcome=pending` → consume (applied 1, `Recorded 1 replay
  outcome(s)`) → listing `--json` shows `"outcome": "applied"`,
  `--outcome pending` returns `[]`, `--outcome applied` returns
  the row; a real uvicorn server served `/dead-letter-replays`
  (`[(1, 'applied')]`), `?outcome=applied`, `/dead-letter-replays/latest`,
  and `/dead-letter-replays/1` (scalar `applied`, 1 embedded
  outcome), and `?outcome=nope` returned 422.
- **Tests: 136 passed** (126 previous, all still green, plus 10
  M15). No schema version change, so no version-constant updates
  were needed in earlier tests.

### Still NOT done (stated plainly)

- The status is derived at read time, so it is only as fresh as
  the last completed consume run: a replay consumed by a run
  still in progress (or crashed mid-run, M14) stays `pending`
  until a completed run decides it.
- The dead-letter listing (`GET /dead-letters`, `dead-letters`
  CLI) now says whether a dead letter has been replayed — that is
  the M16 section below. What it still does not say is whether
  the replay *worked* (applied / duplicate / dead-lettered
  again); that is the M17 candidate below.
- The Postgres store does not persist outcomes (its schema stays
  at version 1; the path is code-only and unverified in any case).

## M16: replay status on the dead-letter listing (2026-11-13)

### What was built: EXECUTED

- No schema change (still version 6): the status is derived at
  read time from the M13 `dead_letter_replays` table, so no
  migration was needed and no existing row is altered.
- Store API on `SqliteStore`: `latest_replays_for_dead_letters(dead_letters)`
  returns `{record_id: StoredDeadLetterReplay | None}` for a whole
  listing in **one query** (`WHERE dead_letter_id IN (...) ORDER BY id
  DESC`, first row per (dead_letter_id, group) wins), keyed to each
  dead letter's own group. A dead letter with no replay row for its
  group maps to `None` (not replayed, not failed); a replay recorded
  for a different group never leaks into a dead letter's status;
  empty input returns `{}` without querying. A dead letter replayed
  twice maps to the newer replay.
- API (version 0.11.0): every dead-letter response now carries
  `replay_status` — `"replayed"` when a replay exists for the dead
  letter's own group, `"not_replayed"` otherwise — plus
  `latest_replay_id` (the newest replay's row id, or null). That
  covers `GET /dead-letters` and `GET /dead-letters/latest`. The
  listing additionally accepts `?replay_status=` to filter to one
  status; an unknown status is a 422 naming the allowed values.
  Filtering happens after enrichment, so it sees the same statuses
  the rows carry.
- CLI: `dead-letters` prints `replay=#N` (or `replay=none`) on every
  human-readable line and includes `"replay_status"` and
  `"latest_replay_id"` in `--json` output (including `--latest`);
  new `--replay-status` flag with choices `replayed` /
  `not_replayed` (an unknown value is rejected by argparse,
  exit 2). A filter matching nothing prints the existing "No
  dead letters recorded." line.
- Docs: `docs/OBSERVABILITY.md` updated (title, new M16 section);
  README updated (endpoints, M16 section, test count).

### Evidence: EXECUTED (`tests/test_m16.py`, 9 tests)

- Store: empty input returns `{}`; an unreplayed dead letter maps
  to `None`; after a replay the same lookup returns the replay row
  (replay 1, dead letter 1, group `reconciliation-v1`, event
  `evt-poison-1`); double replay maps to the newer replay (id 2);
  a replay recorded by hand for another group does not leak
  (status stays `None` until the letter's own group replays it,
  then the lookup returns that replay, id 2).
- API: the listing and latest endpoint all show `not_replayed`
  with `latest_replay_id` null, then `replayed` with id 1 after
  the replay; `?replay_status=replayed` / `not_replayed` return
  exactly the matching rows (newest first), and an unknown status
  is 422; a second app instance on the same DB serves the same
  status.
- CLI: human output carries `replay=none` then `replay=#1`;
  `--json` and `--latest --json` carry both fields;
  `--replay-status replayed` / `not_replayed` return exactly the
  matching rows; an unknown `--replay-status` value exits 2.
- Live check beyond the tests: real CLI produce (4 sample events
  + 1 poison sale) → consume (applied 4, dlq 1) → `dead-letters`
  shows `replay=none` → `dead-letter-replay --corrections
  '{"quantity_sold": 5}'` (replay #1, offset 5) → `dead-letters
  --json` shows `"replay_status": "replayed"`,
  `"latest_replay_id": 1`, `--replay-status not_replayed` returns
  no rows; a real uvicorn server served `/dead-letters`
  (`replay_status` replayed, id 1), `?replay_status=replayed`,
  `/dead-letters/latest`, and `?replay_status=nope` returned 422.
- **Tests: 145 passed** (136 previous, all still green, plus 9
  M16). No schema version change, so no version-constant updates
  were needed in earlier tests.

### Still NOT done (stated plainly)

- The status is derived at read time, so it is only as fresh as
  the recorded replay history: a replay recorded by hand in the
  `dead_letter_replays` table (not through `replay_dead_letter`)
  would still show, but replays are only recorded through that
  path in practice.
- The status says the dead letter *was* replayed, not whether the
  replay worked. A letter whose replay was applied and one whose
  replay was dead-lettered again both read `"replayed"` here;
  the replay's outcome lives on the replay listing (M15).
  **Superseded by M17 below:** the outcome is now carried on the
  dead-letter listing as well.
- The Postgres store does not persist replays or outcomes (its
  schema stays at version 1; the path is code-only and
  unverified in any case).

## M17: replay outcome on the dead-letter listing (2026-11-16)

### What was built: EXECUTED

- No schema change (still version 6): the outcome is derived at
  read time from the M13 `dead_letter_replays` and M14
  `dead_letter_replay_outcomes` tables, so no migration was needed
  and no existing row is altered.
- Store API on `SqliteStore`:
  `latest_replay_outcomes_for_dead_letters(dead_letters)`
  returns `{record_id: (replay_or_None, outcome_or_None)}` for a
  whole listing, composing the two existing one-query lookups
  (M16 replays, then M15 outcomes for those replays). A dead
  letter with no replay for its group maps to `(None, None)`; a
  replayed letter with no outcome row for its group maps to
  `(replay, None)` (pending, not failed); otherwise the pair is
  the latest replay and its latest outcome for the letter's own
  group. A dead letter replayed twice maps to the newer replay
  and its outcome; a replay recorded for a different group never
  leaks into a dead letter's status; empty input returns `{}`
  without querying.
- API (version 0.12.0): every dead-letter response now carries
  `replay_outcome` — `"not_replayed"` when no replay exists for
  the letter's own group, `"pending"` when the latest replay has
  no outcome row yet, or the latest replay's latest outcome
  (`"applied"` / `"duplicate"` / `"dead_lettered"`). That covers
  `GET /dead-letters` and `GET /dead-letters/latest`, alongside
  the M16 `replay_status` and `latest_replay_id`. The listing
  additionally accepts `?replay_outcome=` to filter to one
  outcome (`not_replayed` and `pending` included); an unknown
  value is a 422 naming the allowed values. The two filters
  compose (`?replay_status=replayed` with
  `?replay_outcome=pending` finds replays still awaiting a
  consume run). Filtering happens after enrichment, so it sees
  the same statuses the rows carry.
- CLI: `dead-letters` prints `outcome=<status>` on every
  human-readable line and includes `"replay_outcome"` in `--json`
  output (including `--latest`); new `--replay-outcome` flag with
  choices `not_replayed` / `pending` / `applied` / `duplicate` /
  `dead_lettered` (an unknown value is rejected by argparse,
  exit 2). It composes with the existing `--replay-status`
  filter. A filter matching nothing prints the existing "No
  dead letters recorded." line.
- Docs: `docs/OBSERVABILITY.md` updated (title, new M17 section);
  README updated (endpoints, M17 section, test count); the
  `sqlite_store.py` module docstring now lists M17 with M15/M16.

### Evidence: EXECUTED (`tests/test_m17.py`, 11 tests)

- Store: empty input returns `{}`; an unreplayed dead letter
  maps to `(None, None)`; a replayed-but-not-consumed letter maps
  to `(replay 1, None)`; after the next consume the same lookup
  returns `(replay 1, applied)` with its consumption run id;
  double replay maps to the newer replay and its outcome
  (replay 2, `duplicate`); a state-failure replay dead-lettered
  again gives `dead_lettered` with `new_dead_letter_id` 2, while
  the new dead letter itself maps to `(None, None)`; an outcome
  recorded for another group does not leak (status stays
  `(None, None)` until the letter's own group replays it, then
  the pair is the own-group replay and, after the consume, its
  `duplicate` outcome).
- API: the listing and latest endpoint show `not_replayed`, then
  `pending` after the replay, then `applied` after the consume;
  `?replay_outcome=pending` / `not_replayed` / `applied` /
  `duplicate` / `dead_lettered` return exactly the matching rows
  (newest first), the two filters compose, and an unknown value
  is 422; a second app instance on the same DB serves the same
  outcome.
- CLI: human output carries `outcome=not_replayed` then
  `outcome=pending` then `outcome=applied`; `--json` and
  `--latest --json` carry the field; `--replay-outcome pending` /
  `not_replayed` return exactly the matching rows;
  `--replay-outcome applied` with no match prints the no-rows
  line; the two filters compose; an unknown `--replay-outcome`
  value exits 2.
- Live check beyond the tests: real CLI produce (4 sample events
  + 1 poison sale) → consume (applied 4, dlq 1) → `dead-letters`
  shows `outcome=not_replayed` → `dead-letter-replay
  --corrections '{"quantity_sold": 5}'` (replay #1, offset 5) →
  `dead-letters --json` shows `"replay_outcome": "pending"` →
  consume (applied 1, `Recorded 1 replay outcome(s)`) →
  `dead-letters --json` shows `"replay_outcome": "applied"`,
  `--replay-outcome applied` returns the row, `--replay-outcome
  pending` prints the no-rows line; a real uvicorn server served
  `/dead-letters` (`[(1, 'applied')]`), `?replay_outcome=applied`,
  `?replay_outcome=pending` (`[]`), `/dead-letters/latest`
  (`replayed`, id 1, `applied`), and `?replay_outcome=nope`
  returned 422.
- **Tests: 156 passed** (145 previous, all still green, plus 11
  M17). No schema version change, so no version-constant updates
  were needed in earlier tests.

### Still NOT done (stated plainly)

- The outcome is derived at read time, so it is only as fresh as
  the last completed consume run: a replay consumed by a run
  still in progress (or crashed mid-run, M14) stays `"pending"`
  until a completed run decides it.
- The listing now answers the whole queue per letter, but there
  is still no aggregate view: an operator wanting "how many
  letters are still awaiting a fix, per group" must count the
  listing rows themselves. **Superseded by M18 below:** a
  dead-letter queue summary (counts by group and `replay_outcome`)
  is now derived at read time from the same tables, served by one
  endpoint and one CLI command.
- The Postgres store does not persist replays or outcomes (its
  schema stays at version 1; the path is code-only and
  unverified in any case).

## M18: dead-letter queue summary (2026-11-18)

### What was built: EXECUTED

- No schema change (still version 6): the counts are derived at
  read time from the M12/M13/M14 tables, so no migration was needed
  and no existing row is altered.
- Store API on `SqliteStore`: `dead_letter_queue_summary(group=None)`
  returns `{group: {"total": n, "not_replayed": n, "pending": n,
  "applied": n, "duplicate": n, "dead_lettered": n}}` for every
  group with recorded dead letters, in **one query** (each dead
  letter classified by its latest replay for its own group — the
  `MAX(id)` per (dead_letter_id, group) — and that replay's latest
  outcome for its group, then `GROUP BY group_name,
  replay_outcome`). Every row carries all five buckets plus
  `total`, zeros included, so a group with nothing awaiting a fix
  reads as zeros, not as a missing row. `group` restricts to one
  consumer group; an unknown group returns `{}`. Empty store
  returns `{}`.
- `pharmaflow/observability.py`:
  `render_dead_letter_queue_summary_prometheus` renders per-group,
  per-outcome `pharmaflow_dead_letters_by_outcome_total` gauges,
  all five outcomes per group **including zeros** (a zero is the
  operator's answer, not missing data — unlike the M14 outcome
  gauge, which omits unrecorded outcomes). An empty mapping renders
  nothing.
- API (version 0.13.0): `GET /dead-letter-summary` (one row per
  group, sorted by group name; `?group=` restricts to one group;
  an unknown group — or an empty store — returns `[]`), and
  `/metrics` renders the per-group, per-outcome summary gauges
  when any dead letter is recorded. No recorded dead letter means
  no summary gauge, as before.
- CLI: `dead-letter-summary --db <file> [--group G] [--json]`
  prints one line per group (`group=... total=N
  not_replayed=N pending=N applied=N duplicate=N
  dead_lettered=N`); `--json` prints the same rows as JSON; an
  empty store (or a group with no letters) prints "No dead
  letters recorded."
- Docs: `docs/OBSERVABILITY.md` updated (title, metrics table row,
  new M18 section); README updated (endpoints, M18 section, test
  count); the `sqlite_store.py` module docstring now lists M18.

### Evidence: EXECUTED (`tests/test_m18.py`, 11 tests)

- Store: empty store returns `{}` (and `{}` for a group filter);
  two unreplayed letters map to `not_replayed 2`; a replayed
  letter reads `pending 1` before the consume and `applied 1`
  after it; a double replay maps to the *newer* replay's outcome
  (`duplicate`, not `applied`); a state-failure replay
  dead-lettered again gives `dead_lettered 1` plus the new dead
  letter's `not_replayed 1` (total 2).
- Cross-check: the summary counts equal the buckets the M17
  listing assigns to the same rows (one applied, one pending in
  the mixed scenario), so the two views cannot disagree.
- Two groups: the second group re-reads the same events (valid
  ones duplicates, poison ones re-dead-lettered under its name);
  replaying only the first group's letter leaves the second
  group's letters `not_replayed`; the group filter returns only
  the requested group; an unknown group returns `{}`.
- Prometheus render asserted (all five outcomes per group,
  zeros included; empty mapping renders nothing).
- API: empty store gives `[]`; after the scenario the summary
  row is `total 2, not_replayed 1, pending 0, applied 1,
  duplicate 0, dead_lettered 0`; `?group=` filters; an unknown
  group gives `[]`; a second app instance on the same DB serves
  the same summary; `/metrics` carries
  `pharmaflow_dead_letters_by_outcome_total{group="reconciliation-v1",outcome="not_replayed"} 1`
  (and `pending 0`), and no summary gauge on an empty store.
- CLI: human output, `--json`, `--group` filter, and the
  no-rows line asserted.
- Live check beyond the tests: real CLI produce (1 valid + 2
  poison events) → consume (applied 1, dlq 2) →
  `dead-letter-summary` shows `total=2 not_replayed=2` →
  `dead-letter-replay --corrections '{"quantity_sold": 5}'`
  (replay #1) → summary shows `not_replayed=1 pending=1` →
  consume (applied 1, `Recorded 1 replay outcome(s)`) →
  `dead-letter-summary --json` shows `total=2 not_replayed=1
  applied=1`; a real uvicorn server served
  `/dead-letter-summary`, `?group=reconciliation-v1`,
  `?group=nope` (`[]`), and `/metrics` with all five
  `pharmaflow_dead_letters_by_outcome_total` gauges, and
  `/dead-letters` still serves the per-letter listing alongside.
- **Tests: 167 passed** (156 previous, all still green, plus 11
  M18). No schema version change, so no version-constant updates
  were needed in earlier tests.

### Still NOT done (stated plainly)

- The summary is derived at read time, so it is only as fresh as
  the recorded history: a dead letter from a crash-interrupted
  run lives in the broker DLQ topic only and is not counted, and
  a replay consumed by a run still in progress stays `"pending"`
  until a completed run decides it.
- The summary counts recorded dead letters only. It does not
  count poison events still sitting in the broker DLQ topic that
  no completed consume run has recorded; the live DLQ size is
  still the M8 broker snapshot gauge.
- **Superseded by M19 below:** the summary rows now carry the
  oldest unresolved letter's `recorded_at` and age, so an
  operator can see how long the oldest unfixed poison event has
  been waiting.
- The Postgres store does not persist dead letters, replays, or
  outcomes (its schema stays at version 1; the path is code-only
  and unverified in any case).

## M19: dead-letter queue aging (2026-11-20)

### What was built: EXECUTED

- No schema change (still version 6): the aging is derived at
  read time from the M12/M13/M14 tables, so no migration was
  needed and no existing row is altered.
- Store API on `SqliteStore`: `dead_letter_queue_summary(group=None,
  now=None)` — every group row now also carries
  `oldest_unresolved_at` (the `recorded_at` of the group's oldest
  recorded dead letter still awaiting a fix) and
  `oldest_unresolved_age_seconds` (whole seconds from that
  timestamp to `now`). "Unresolved" means `not_replayed` or
  `pending`. A `dead_lettered` letter does not count: its replay
  failed again, and the new dead letter that failure produced is
  the unresolved one. A group with no unresolved letter carries
  both fields as `None`. `now` is an optional aware `datetime`
  (default: the current UTC time; a naive value is read as UTC)
  so tests can pin the clock; a `recorded_at` in the future reads
  as age 0, never negative (helper `_age_seconds`, next to
  `_now()`). The aging comes from a second aggregate query over
  the same classification the M18 counts and the M17 listing
  use — `MIN(dl.recorded_at)` where the letter classifies as
  `not_replayed` or `pending` — so the three views can never
  disagree.
- `pharmaflow/observability.py`:
  `render_dead_letter_queue_summary_prometheus` additionally
  renders one
  `pharmaflow_dead_letter_oldest_unresolved_age_seconds{group}`
  gauge per group that has an unresolved letter; a group with
  none serves no age gauge (there is no oldest letter to age),
  while its count gauges still render. The render reads the
  aging fields with `.get`, so an M18-shaped summary (no aging
  keys) still renders its counts.
- API (version 0.14.0): `GET /dead-letter-summary` rows carry
  the two aging fields (they flow through the existing row
  construction), and `/metrics` renders the age gauge per group
  with an unresolved letter.
- CLI: `dead-letter-summary` prints
  `oldest_unresolved=<timestamp> (<age>s ago)` on every
  human-readable line, or `oldest_unresolved=none` when the
  group has no unresolved letter; `--json` carries both fields.
- Docs: `docs/OBSERVABILITY.md` updated (title, metrics table
  row, new M19 section); README updated (M19 section, test
  count 179); the `sqlite_store.py` module docstring now lists
  M19 with M18.
- M18 tests updated, not weakened in what they cover: the
  exact-dict assertions on summary rows now compare the count
  fields only (`_counts_only` helper), because the aging fields
  depend on the wall clock at record time and cannot be pinned
  in those tests; the M19 tests below cover the aging fields
  with a pinned clock.

### Evidence: EXECUTED (`tests/test_m19.py`, 12 tests)

- Store: empty store returns `{}`; two unreplayed letters with
  pinned `recorded_at` (12:00 and 13:00, `now` 14:00) read
  oldest 12:00, age 7200; a replayed-but-not-consumed letter
  stays the oldest unresolved (`pending`, age 7200); after the
  consume applies it the oldest moves to the other letter
  (13:00, age 3600), and with both applied both aging fields
  are null; a state-failure replay dead-lettered again gives
  the new letter as oldest (not the older original, which is
  `dead_lettered`); a double replay maps to the newer replay's
  `duplicate` outcome with null aging fields.
- Two groups: each group's oldest is its own earlier letter
  (first group 13:00/3600 after its #1 applied, second group
  12:00/7200); the group filter returns only the requested
  group; an unknown group returns `{}`.
- A `recorded_at` in the future (both letters pinned after
  `now`) reads age 0, never negative.
- Cross-check: the summary's oldest unresolved letter is the
  oldest letter the M17 listing classifies `not_replayed` or
  `pending` (one applied, one pending in the mixed scenario),
  so the two views cannot disagree.
- Prometheus render asserted (age gauge present with the pinned
  value; absent for a group with no unresolved letter while its
  count gauges still render; an M18-shaped row without aging
  keys still renders its counts; empty mapping renders nothing).
- API: empty store gives `[]`; after the scenario the row
  carries `oldest_unresolved_at` equal to the unresolved
  letter's `recorded_at` and an integer age >= 0, and
  `/metrics` carries the age gauge; after applying the last
  letter both fields are null and the gauge is gone.
- CLI: human output carries `oldest_unresolved=<timestamp>
  (<age>s ago)`; `--json` carries both fields; after applying
  the last letter the line ends `oldest_unresolved=none`.
- Live check beyond the tests: real CLI produce (4 sample
  events + 2 poison sales) → consume (applied 4, dlq 2) →
  `dead-letter-summary` shows `total=2 not_replayed=2
  oldest_unresolved=2026-11-21T03:54:56.293054+00:00 (0s ago)`
  → `dead-letter-replay --corrections '{"quantity_sold": 5}'`
  (replay #1) → summary shows `not_replayed=1 pending=1`,
  oldest unchanged → consume (applied 1, `Recorded 1 replay
  outcome(s)`) → `dead-letter-summary --json` shows `total=2
  not_replayed=1 applied=1` with the oldest now the second
  letter's timestamp, age 0; a real uvicorn server served
  `/dead-letter-summary` (age 12s at read time) and `/metrics`
  with the
  `pharmaflow_dead_letter_oldest_unresolved_age_seconds` gauge.
- **Tests: 179 passed** (167 previous, all still green, plus 12
  M19). No schema version change, so no version-constant updates
  were needed in earlier tests.

### Still NOT done (stated plainly)

- The aging is derived at read time, so it is only as fresh as
  the recorded history: a dead letter from a crash-interrupted
  run lives in the broker DLQ topic only and is not aged, and
  a replay consumed by a run still in progress stays `"pending"`
  until a completed run decides it.
- The summary ages recorded dead letters only. It does not age
  poison events still sitting in the broker DLQ topic that no
  completed consume run has recorded; the live DLQ size is
  still the M8 broker snapshot gauge.
- **Superseded by M20 below:** the summary's oldest letter can
  now be replayed directly, without looking up its record id.
- The Postgres store does not persist dead letters, replays, or
  outcomes (its schema stays at version 1; the path is code-only
  and unverified in any case).

## M20: oldest-first replay (2026-11-23)

### What was built: EXECUTED

- No schema change (still version 6): the selection is one query
  over the M12/M13 tables, and the replay itself is the same M13
  re-publish, so no migration was needed and no existing row is
  altered.
- Store API on `SqliteStore`: `oldest_unreplayed_dead_letter(group)`
  returns the group's oldest recorded dead letter with no replay
  for its own group (`NOT EXISTS` on `dead_letter_replays` keyed
  to the dead letter and its own group), ordered by `recorded_at`
  then row id, or `None` when the group has no unreplayed letter.
  Which letter counts as the oldest is a deliberate choice, not an
  oversight: a letter whose latest replay is still pending already
  has a replay in flight, and replaying it again would only
  publish a duplicate the consumer dedupes by event id, so it is
  skipped; a letter whose replay was dead-lettered again is
  superseded by the new dead letter that failure produced, so that
  new row is the candidate instead; a replay recorded for a
  different group never counts for this group. This is narrower
  than M19's "unresolved" (`not_replayed` or `pending`): the M19
  age gauge answers how long the oldest unfixed poison event has
  waited, while replay-oldest answers which letter still needs a
  replay action.
- `streaming.replay_oldest_dead_letter(log_dir, db_path, group,
  corrections=None)`: finds that letter and delegates to
  `replay_dead_letter` with its record id, so the same validation,
  event-id, and recording rules apply — the corrected event is
  published through the normal consumer path, and its outcome is
  decided by the next `stream-consume` run. A group with no
  unreplayed letter raises `ValueError` and records nothing; a
  payload that still fails validation raises `EventValidationError`
  the same way `replay_dead_letter` does, and the letter stays
  replayable.
- API (version 0.15.0): `POST /dead-letters/replay-oldest`
  (201; body `{"group": "...", "corrections": {...}}`, the group
  is required; the response is the recorded replay with
  `outcome` always `"pending"` — the same shape as the M13
  endpoint). 404 when the group has no unreplayed letter, 422
  when the group is missing, the corrections are not a JSON
  object, or the corrected payload still fails validation, 400
  for a replay that cannot proceed, 503 when no broker log
  directory is configured via `PHARMAFLOW_STREAM_LOG_DIR`.
- CLI: `dead-letter-replay-oldest --db <file> --log-dir <dir>
  --group G [--corrections '{"field": value}']` (exit 2 on a
  missing DB, bad JSON, no unreplayed letter, or still-invalid
  corrections).
- Docs: `docs/OBSERVABILITY.md` updated (title, new M20 section);
  README updated (endpoints, M20 section, test count); the
  `sqlite_store.py` module docstring now lists M20.

### Evidence: EXECUTED (`tests/test_m20.py`, 12 tests)

- Store: empty store returns `None`; two unreplayed letters
  with pinned `recorded_at` (12:00 and 13:00) return #1, then
  #2 after #1 is replayed; a pending letter is skipped even
  though it is older (the candidate is #2); a state-failure
  replay dead-lettered again gives the new letter #2 as the
  candidate, not the older original #1; a replay recorded for
  another group does not count (the letter stays the candidate
  for its own group); two letters with the same `recorded_at`
  tie-break by row id (#1).
- Function: replay-oldest with corrections replays #1 then #2
  in age order (replay ids 1 and 2), each applying on the next
  consume (MED-001 100 to 95, MED-002 50 to 46); a
  still-invalid correction raises `EventValidationError`,
  records nothing, and leaves the letter replayable; a group
  with nothing to replay raises `ValueError`.
- Cross-check: the letter replay-oldest picks is the oldest
  letter the M17 listing classifies `not_replayed`, so the two
  views cannot disagree.
- API: empty store gives 404; missing or empty group 422;
  non-object corrections 422; unknown group 404; a
  still-invalid correction is 422 and records nothing; two
  successful calls return 201 with `dead_letter_id` 1 then 2
  and `outcome` pending; the third call is 404; a second app
  instance on the same DB serves the same replay history; an
  app without a broker log dir returns 503 naming
  `PHARMAFLOW_STREAM_LOG_DIR`.
- CLI: empty queue exits 2 naming the missing letter; bad JSON
  exits 2 and records nothing; two successful calls print
  `oldest unreplayed dead letter #1` / `#2` with replay ids;
  the third call exits 2.
- Live check beyond the tests: real CLI produce (4 sample
  events + 2 poison sales) → consume (applied 4, dlq 2) →
  `dead-letter-summary` shows `total=2 not_replayed=2
  oldest_unresolved=<ts> (0s ago)` →
  `dead-letter-replay-oldest --corrections '{"quantity_sold": 5}'`
  (replay #1 for letter #1) → summary shows `not_replayed=1
  pending=1`, oldest unchanged (13s ago) → consume (applied 1,
  `Recorded 1 replay outcome(s)`) → stock MED-002, consume →
  `dead-letter-replay-oldest --corrections '{"quantity_sold": 4}'`
  (replay #2 for letter #2) → consume (applied 1, `Recorded 1
  replay outcome(s)`) → `dead-letter-summary --json` shows
  `total=2 applied=2` with both aging fields null → a further
  `dead-letter-replay-oldest` exits 2 (`no unreplayed dead
  letter recorded for group 'reconciliation-v1'`); a real
  uvicorn server served `POST /dead-letters/replay-oldest`
  (201, replay #1 for letter #1, then 201, replay #2 for
  letter #2), a third POST returned 404, a missing group
  returned 422, `/dead-letter-replays` listed both replays,
  `/dead-letter-summary` showed `pending 2` with the age gauge
  at 3s, and a second server without a broker log dir returned
  503 naming `PHARMAFLOW_STREAM_LOG_DIR`.
- **Tests: 191 passed** (179 previous, all still green, plus 12
  M20). No schema version change, so no version-constant updates
  were needed in earlier tests.

### Still NOT done (stated plainly)

- Replay-oldest always acts on the oldest letter that still
  needs a replay. There is no way to replay the *second*
  oldest without replaying the first, or to replay the oldest
  letter of a group other than by naming the group — the
  operator still picks the group, and the queue order within
  it is fixed at oldest first.
- The Postgres store does not persist dead letters, replays, or
  outcomes (its schema stays at version 1; the path is code-only
  and unverified in any case).
- **Superseded in part by M21 below:** the operator can now
  preview which letter replay-oldest would act on and what the
  corrected payload would be, before publishing anything. The
  fixed oldest-first order itself is unchanged.

## M21: oldest-first replay preview (2026-11-25)

### What was built: EXECUTED

- No schema change (still version 6): the preview reads the
  same M12/M13 tables and the same broker record a replay
  reads, and writes nothing.
- `streaming.ReplayPreview` plus
  `preview_oldest_dead_letter_replay(log_dir, db_path, group,
  corrections=None)`: selects the group's oldest unreplayed
  dead letter (the M20 selection), reads the original record
  back from the broker, applies the corrections, and runs the
  same validation — then stops. Nothing is published and
  nothing is recorded, so the letter stays the replay-oldest
  candidate. The preview carries the letter (id, source
  coordinates, the errors that dead-lettered it, recorded_at),
  the original payload, the corrected payload, and `valid`
  plus `validation_errors`. A still-invalid fix is reported in
  the preview, not raised; the structural failures keep
  raising `ValueError` (no unreplayed letter, original record
  missing from the broker log, broker record at the letter's
  coordinates carrying a different event id).
- The preview and the real replay share one preparation path
  (`_prepare_replay`, extracted from `replay_dead_letter` in
  this milestone), so a valid preview's corrected payload is
  exactly the parsed event a replay publishes; an invalid
  preview shows the attempted overlay. Replay behaviour is
  unchanged: an event-id-changing correction still raises
  `ValueError`, a still-invalid payload still raises
  `EventValidationError`, and the M13/M20 tests pass
  unmodified. A valid preview validates the payload only —
  whether the replayed event applies at consume time is still
  decided by the next `stream-consume` run (a state-failure
  sale previews valid and dead-letters again until its SKU
  exists; asserted in tests).
- API (version 0.16.0): `POST /dead-letters/replay-oldest/preview`
  (200; same body as M20, group required; a still-invalid
  payload is a 200 preview with `valid` false). 404 when the
  group has no unreplayed letter, 422 when the group is
  missing or the corrections are not a JSON object, 400 for a
  preview that cannot proceed, 503 when no broker log
  directory is configured.
- CLI: `dead-letter-replay-oldest --dry-run` prints the
  preview (letter, source, original errors, original and
  corrected payloads, validation result) and exits 0 when a
  preview is produced, including an invalid one; `--json`
  prints the preview as JSON. Exit 2 keeps the M20 meanings
  (missing DB, bad JSON, no unreplayed letter).
- Docs: `docs/OBSERVABILITY.md` updated (title, new M21
  section); README updated (endpoints, M21 section, test
  count).

### Evidence: EXECUTED (`tests/test_m21.py`, 11 tests)

- Valid preview: letter #1 selected with pinned timestamps,
  original quantity -2 and corrected quantity 5 shown, broker
  lag and per-partition end offsets identical before and
  after, replay count 0, letter #1 still the candidate.
- Preview then replay: the replay acts on the previewed
  letter and its recorded `corrected_event` equals the
  preview's exactly; the next consume applies it (MED-001
  100 to 95).
- Invalid fix (quantity -5, and no corrections): `valid`
  false with the quantity error named, attempted overlay
  shown, broker state unchanged, nothing recorded. An
  event-id-changing correction previews invalid with the
  event-id error.
- Selection matches M20: a pending letter is skipped (the
  preview shows letter #2); a state-failure letter previews
  payload-valid and still dead-letters again on the real
  replay until its SKU exists; no unreplayed letter and a
  missing broker record raise `ValueError` and record
  nothing.
- API: 404/422 cases, invalid fix returns 200 with `valid`
  false, valid preview returns the payloads, `/dead-letter-replays`
  stays empty after previews, the real replay then returns
  201 with a `corrected_event` equal to the preview's; an app
  without a broker log dir returns 503.
- CLI: empty queue exits 2; dry run prints the preview with
  `validation: valid` and records nothing; an invalid fix
  exits 0 with `validation: INVALID`; `--json` parses with
  `dry_run` true; the real replay afterwards is replay #1.
- Live check beyond the tests: real CLI produce (stock + 1
  poison sale) → consume (applied 1, dlq 1) → dry run with an
  invalid fix (INVALID, exit 0) → dry run `--json` with a
  good fix (`valid` true) → `dead-letter-replays` still
  empty → real replay-oldest (replay #1) → consume applied
  it → summary `total=1 applied=1`; a real uvicorn server
  served the preview endpoint (200 valid, 200 with `valid`
  false for the invalid fix, 422 for a missing group),
  `/dead-letter-replays` stayed `[]` after the previews, and
  the real replay-oldest POST returned 201 with the
  previewed payload.
- **Tests: 202 passed** (191 previous, all still green, plus
  11 M21). No schema version change, so no version-constant
  updates were needed in earlier tests.

### Still NOT done (stated plainly)

- The preview covers the oldest-first path only. Previewing
  a replay for an explicit record id (`dead-letter-replay`
  by id) is not built; the shared `_prepare_replay` path is
  where it would attach. **Superseded by M22 below:** the
  by-id preview is built on that same path.
- The preview validates the payload, not apply-time state:
  a preview-valid event can still dead-letter again at
  consume time (unknown SKU, negative stock), and the
  preview says so rather than predicting the outcome.
- The Postgres store does not persist dead letters, replays,
  or outcomes (its schema stays at version 1; the path is
  code-only and unverified in any case).

## M22: replay preview by record id (2026-11-27)

### What was built: EXECUTED

- `streaming.preview_dead_letter_replay(log_dir, db_path,
  record_id, corrections=None, group=None)`: the dry run for
  the M13 by-id replay, extending the M21 preview to an
  explicit record id so any recorded letter can be checked
  before replay, not only the group's oldest. It runs the
  same `_prepare_replay` path (original record read back,
  corrections overlaid, `parse_event` plus event-id rules)
  and stops: nothing is published, nothing is recorded, and
  the letter stays replayable. There is no candidate
  selection — a letter that already has a replay can still
  be previewed. The preview's `group` mirrors
  `replay_dead_letter` (the group a real replay would record
  under: the letter's own group unless overridden). Preview
  assembly is shared with M21 (`_build_preview`), so the two
  previews report identical fields for the same letter and
  corrections. Replay behaviour is unchanged.
- API (version 0.17.0): `POST
  /dead-letters/{record_id}/replay/preview` (200; same body
  as the M13 replay; a still-invalid payload is a 200
  preview with `valid` false). 404 for an unknown id, 422
  when the corrections are not a JSON object, 400 for a
  preview that cannot proceed, 503 when no broker log
  directory is configured.
- CLI: `dead-letter-replay --dry-run` prints the preview
  and exits 0 when a preview is produced, including an
  invalid one; `--json` prints the preview as JSON. Exit 2
  keeps the M13 meanings (missing DB, bad JSON, unknown id).
  Preview printing is shared with the M21 dry run
  (`_print_replay_preview`).
- Docs: `docs/OBSERVABILITY.md` updated (title, new M22
  section); README updated (endpoints, M22 section, test
  count).

### Evidence: EXECUTED (`tests/test_m22.py`, 12 tests)

- Valid preview by id on letter #2 (not the oldest):
  original quantity -3 and corrected quantity 4 shown,
  broker lag and per-partition end offsets identical before
  and after, replay count 0.
- Preview then replay: the replay's recorded
  `corrected_event` equals the preview's exactly; the next
  consume applies it (MED-002 50 to 46 after stocking).
- Invalid fix (quantity -5, and no corrections): `valid`
  false with the quantity error named, attempted overlay
  shown, broker state unchanged, nothing recorded. An
  event-id-changing correction previews invalid with the
  event-id error.
- Unknown id and a missing broker record raise `ValueError`
  and record nothing. A group override previews under the
  override group, and the real replay with the same override
  records under it with the previewed payload. A letter
  with a replay already in flight still previews by id
  (no candidate selection). For the same letter and
  corrections the by-id preview's `to_dict()` equals the
  M21 oldest-first preview's exactly.
- API: 404/422 cases, invalid fix returns 200 with `valid`
  false, valid preview returns the payloads,
  `/dead-letter-replays` stays empty after previews, the
  real replay then returns 201 with a `corrected_event`
  equal to the preview's; an app without a broker log dir
  returns 503.
- CLI: unknown id exits 2; dry run prints the preview with
  `validation: valid` and records nothing; an invalid fix
  exits 0 with `validation: INVALID`; `--json` parses with
  `dry_run` true; the real replay afterwards is replay #1.
- Live check beyond the tests: real CLI produce (stock + 2
  poison sales) → consume (applied 1, dlq 2) → dry run on
  #2 with an invalid fix (INVALID, exit 0) → dry run `--json`
  with a good fix (`valid` true) → `dead-letter-replays`
  still empty → unknown id exit 2 → real replay of #2
  (replay #1) → consume applied it → summary `total=2
  applied=1`; a real uvicorn server served the preview
  endpoint (200 valid, 200 with `valid` false for the
  invalid fix, 404 unknown id, 422 non-object corrections),
  `/dead-letter-replays` still held only replay #1 after
  the previews, and the real replay POST returned 201 with
  a payload equal to the preview's.
- **Tests: 214 passed** (202 previous, all still green, plus
  12 M22). No schema version change, so no version-constant
  updates were needed in earlier tests.

### Still NOT done (stated plainly)

- Both replay paths now have dry runs, but there is no
  batch replay: an operator clearing several state-failure
  letters (payload-valid, e.g. sales for SKUs stocked since)
  still replays them one at a time.
- The preview validates the payload, not apply-time state:
  a preview-valid event can still dead-letter again at
  consume time (unknown SKU, negative stock), and the
  preview says so rather than predicting the outcome.
- The Postgres store does not persist dead letters, replays,
  or outcomes (its schema stays at version 1; the path is
  code-only and unverified in any case).

## M24: batch replay preview (2026-12-02)

### What was built: EXECUTED

- `streaming.preview_batch_replay(log_dir, db_path, group,
  limit=20)` plus `BatchReplayPreviewResult` /
  `BatchReplayPreviewEntry`: the dry run for the M23 batch.
  It examines the same unreplayed letters, in the same
  oldest-first order and under the same limit, then stops:
  nothing is published and nothing is recorded, so every
  examined letter stays a candidate for the real batch. A
  payload-valid letter is reported as `would_replay` with
  the exact parsed payload a real batch would publish; a
  letter needing corrections, or one that cannot be read
  back from the broker, is reported as `would_skip` with
  the same errors the real batch would carry.
- Selection and preparation are shared with M23
  (`_examine_batch_letters`, extracted in this milestone,
  plus `_validated_batch_limit`), so the preview and the
  real batch cannot drift on candidate order, validation,
  or per-letter errors. Real batch behaviour is unchanged:
  the M23 tests pass unmodified, and a preview-then-batch
  test asserts the recorded replay payload equals the
  previewed payload exactly.
- API (version 0.19.0): `POST
  /dead-letters/replay-batch/preview` (200; same body as
  M23; an empty queue is a 200 empty preview). 422 when
  the group is missing or the limit is not a positive
  integer, 503 when no broker log directory is configured.
- CLI: `dead-letter-replay-batch --dry-run` prints the
  would-replay / would-skip report and exits 0 when a
  preview is produced; `--json` prints the preview as
  JSON with `dry_run` true. Exit 2 keeps the M23 meanings
  (missing DB, bad limit).
- Docs: README updated (M24 section, layout, test count).

### Evidence: EXECUTED (`tests/test_m24.py`, 9 tests)

- Mixed queue (state-failure sale + poison sale): preview
  reports `examined=2 would_replay=1 would_skip=1`, the
  would-replay entry carries the MED-009 payload, the
  would-skip entry names the quantity error; broker lag
  and per-partition end offsets identical before and
  after, replay count 0, both letters still candidates,
  and a second preview returns the identical report.
- Preview then batch: the real batch replays the
  previewed payload exactly (recorded `corrected_event`
  equal), reports the same skip errors, and the next
  consume applies it (MED-009 40 to 35 after stocking).
- Limit caps the examined letters oldest first; an empty
  queue is an empty preview; unreadable letters would
  skip with the structural error and never abort the
  preview; limit validation matches M23 (below 1 raises,
  above 100 clamps).
- API: empty queue returns 200 with `dry_run` true,
  missing group and bad limits return 422, the mixed
  preview returns both entries, `/dead-letter-replays`
  stays empty after previews, and the real batch then
  records a replay whose payload equals the preview's;
  an app without a broker log dir returns 503.
- CLI: empty queue exits 0; dry run prints the
  would-replay / would-skip lines with the summary and
  records nothing; `--json` parses with `dry_run` true;
  a bad limit exits 2.
- Live check beyond the tests: real CLI produce (stock +
  unknown-SKU sale + poison sale) → consume (applied 1,
  dlq 2) → stock MED-009 → consume (applied 1) → dry run
  (`examined=2 would_replay=1 would_skip=1`) → dry run
  `--json` (`dry_run` true) → `dead-letter-replays`
  still empty → real batch (`replayed=1 skipped=1`) →
  consume applied the replay → summary `total=2
  applied=1`; a real uvicorn server served the preview
  endpoint (200 with the remaining would-skip letter,
  422 for a missing group), OpenAPI reported version
  0.19.0 with the preview path present, and
  `/dead-letter-replays` still held only replay #1 after
  the preview.
- **Tests: 233 passed** (224 previous, all still green,
  plus 9 M24). No schema version change, so no
  version-constant updates were needed in earlier tests.

### Still NOT done (stated plainly)

- The preview validates payloads, not apply-time state:
  a would-replay event can still dead-letter again at
  consume time (unknown SKU, negative stock), and the
  preview does not predict that outcome.
- Batch replay still accepts no corrections by design;
  anything needing a fix stays a single replay (M13/M20),
  previewable by id or oldest-first (M21/M22).
- The Postgres store does not persist dead letters,
  replays, or outcomes (its schema stays at version 1;
  the path is code-only and unverified in any case).

## M25: task-path pipeline-run recording (2026-12-04)

### What was built: EXECUTED

- `pharmaflow/task_run.py`: the shared recorder for runs
  executed through the task callables the Airflow DAG
  wires. `recorded_ingest_task` / `recorded_transform_task`
  / `recorded_report_task` run the same task callables with
  the same retries and record each outcome into one
  task-path run row per logical date (`"source":
  "task-path"` in the stored payload; no schema change,
  still version 6). A retried task's latest outcome
  replaces its earlier one in place; a failure is recorded
  before the wrapper re-raises, so Airflow still marks the
  task failed. The logical date resolves from the Airflow
  context (`logical_date` or `ds`), an explicit argument,
  or today.
- The retry loop is shared:
  `orchestration.execute_task_with_retries` now backs both
  `run_daily` and the recorded wrappers, so both paths
  retry identically (M3/M9 tests pass unmodified). A run
  with no recorded outcomes no longer reads as succeeded
  (an abandoned task-path row is not a green run).
- `run_task_path` drives the three recorded wrappers in
  DAG order as the local simulation of the Airflow path;
  a failing task aborts the path with downstream tasks
  recorded as skipped, exactly like `run_daily`. The DAG
  file now wires the recorded wrappers; it remains wiring
  only and is not claimed as executed.
- API (version 0.20.0): `/pipeline-runs` responses carry
  a `source` field (`"task-path"` or `"run-daily"`), and
  the pipeline gauges on `/metrics` carry a matching
  `source` label. CLI: `run-task-path` mirrors
  `run-daily`; `pipeline-runs` shows the source.
- Docs: README corrected (task-path runs are recorded;
  test count 251).

### Evidence: EXECUTED (`tests/test_m25.py`, 18 tests)

- Retry loop: success first try, flaky-then-success
  (attempts=2), exhaustion (attempts=retries+1, error
  preserved).
- Recorder: begin creates and reuses one row per logical
  date; outcomes append and replace in place with
  succeeded/failed_task recomputed; unknown run id
  raises; schema version stays 6.
- Wrappers: real ingest records its outcome and returns
  the task result; a missing data dir records the failure
  (attempts=2) and still raises FileNotFoundError;
  Airflow-context dates (`ds`, `logical_date` datetime)
  converge on one row.
- `run_task_path`: full success records run #1 with all
  three outcomes; a missing data dir aborts with
  transform/report skipped and the failed run still
  recorded; a transform-failure run followed by a fixed
  re-run of the same date reuses the row and succeeds
  with ingest already_imported; `run_daily` on the same
  date appends a separate row and the two histories
  coexist.
- CLI/API/metrics: `run-task-path` exits 0 and prints
  the task-path run id, exits 1 on failure;
  `pipeline-runs` shows `source=task-path`; the API
  serves the task-path run with its source and the
  `source="task-path"` gauge; the source label is absent
  when not requested (M9 form unchanged). The DAG module
  imports without Airflow and wires the recorded
  wrappers.
- Live checks beyond the tests: real CLI `run-task-path`
  on sample data succeeded and recorded run #1;
  `pipeline-runs` showed `source=task-path`; a re-run of
  the same date reused run #1 with ingest
  already_imported, and its transform failure (DuckDB
  view/table catalog error on re-running over an existing
  warehouse file) was reproduced identically by
  `run_daily` on a fresh database, so it is pre-existing
  transform behaviour, not an M25 defect. A real uvicorn
  server served `/pipeline-runs/latest` with
  `source: task-path`, the `source="task-path"` gauge on
  `/metrics`, and OpenAPI version 0.20.0.
- **Tests: 251 passed** (233 previous, all still green,
  plus 18 M25). One M9 assertion updated for the new
  `source` label on `/metrics`. No schema version change.

### Still NOT done (stated plainly)

- No Airflow server run is claimed: there is no Airflow
  in this environment, the DAG is wiring only, and the
  task path is tested at the callable level plus the
  local `run-task-path` simulation.
- Re-running a completed pipeline against the same
  warehouse file failed at transform in both paths
  (pre-M26 behaviour, recorded here when found). **Fixed
  in M26 below:** backfill re-runs of a completed date
  now complete in both paths.
- The Postgres store does not persist pipeline runs
  (unchanged; its path is code-only and unverified).

## M26: transform re-run idempotence (2026-12-07)

### What was built: EXECUTED

- `pharmaflow/transform.py`: the warehouse cleanup in
  `run_transform` now drops each existing object by its
  catalogued kind (`_drop_existing_objects`, one
  `information_schema.tables` lookup per name, in
  dependency order: `inventory_current` first, then the
  `stg_*` views, then the raw tables). The old cleanup
  issued a fixed `DROP TABLE` for every name, and DuckDB
  raises a catalog error when `DROP TABLE` names a view
  (`CatalogException: Existing object "stg_inventory"
  is of type View, trying to drop type Table`), so the
  second run of any completed date failed at transform
  after 3 attempts and skipped the report in both
  `run_daily` and the task path. The drop is driven by
  the catalog, not by assumed kinds, so a warehouse
  whose objects have the opposite kinds (a table where a
  view is expected, or vice versa) rebuilds the same way.
  No schema change, still version 6; no API change, so
  the API stays at version 0.20.0.
- Docs: README test count updated to 259.

### Evidence: EXECUTED (`tests/test_m26.py`, 8 tests)

- `run_transform` twice over the same persistent
  warehouse file (store-backed and CSV-seed paths)
  succeeds both times with identical model counts
  (5/3/5) and all 8 schema tests passing; the rebuilt
  warehouse still holds `stg_inventory` as a view and
  `inventory_current` as a table.
- A hand-built warehouse with swapped kinds
  (`stg_inventory` as a table, `inventory_current` as
  a view) rebuilds cleanly.
- A run that fails the schema tests (duplicate SKU)
  leaves models and raw tables behind, and the next run
  with good data rebuilds cleanly; bad data still fails
  on the first run and on the re-run alike (the fix
  does not swallow real transform failures).
- `run_daily` twice for the same date: both succeed,
  second ingest is `already_imported` for both files,
  inventory stays 5 SKUs / 3 sales, two pipeline-run
  rows recorded, latest succeeded.
- `run_task_path` twice for the same date: both
  succeed, one task-path row per logical date (same
  `run_id`), inventory unchanged.
- CLI `run-daily` twice: exit 0 both times, runs #1
  and #2 both recorded as succeeded.
- Live check beyond the tests: real CLI `run-daily`
  twice then `run-task-path` twice on one database
  (runs #1/#2 run-daily, #3 task-path, all succeeded;
  the task-path re-run reused row #3); a real uvicorn
  server served `/pipeline-runs/latest` (run #3,
  task-path, succeeded, ingest already_imported),
  `/metrics` (`pharmaflow_pipeline_succeeded{
  logical_date="2026-12-07",source="task-path"} 1`,
  `pharmaflow_pipeline_runs_total 3`), and OpenAPI
  version 0.20.0.
- **Tests: 259 passed** (251 previous, all still green,
  plus 8 M26). No schema version change, no API version
  change.

### Still NOT done (stated plainly)

- The warehouse file is rebuilt from scratch on every
  run (full drop + rebuild); no incremental transform
  is claimed or needed at this scale.
- No Airflow server run is claimed (unchanged).
- The Postgres store does not persist pipeline runs
  (unchanged; its path is code-only and unverified).
- The `pipeline_runs` table grows without bound: every
  completed run appends, including same-date re-runs and
  both recording paths. **Superseded by M27 below:**
  old runs can now be pruned while always keeping the
  latest run per source.

## M27: pipeline-run retention (2026-12-09)

### What was built: EXECUTED

- `pharmaflow/sqlite_store.py`: `prune_pipeline_runs(
  keep_per_source=10, dry_run=False)` keeps the newest
  `keep_per_source` rows of each source and deletes the
  rest in one `DELETE ... WHERE id IN (...)`. The source
  is read from each row's stored payload (`"source":
  "task-path"` for M25 rows; M9 rows carry no marker
  and default to `"run-daily"`, the same default the
  API listing uses). The latest run of every source is
  kept by construction: `keep_per_source` below 1 raises
  `ValueError` and above 100 clamps to 100 (the same
  limit rule the M23/M24 batch uses), so a prune can
  never remove the run `/pipeline-runs/latest` serves
  or the gauges on `/metrics` are labelled with. A
  pruned task-path row for an old logical date means a
  later re-run of that date starts a fresh row
  (`find_task_path_run_id` finds nothing) instead of
  reusing the pruned one. With `dry_run` set, nothing
  is deleted and the report describes what a real prune
  would do. The report carries `keep_per_source` /
  `dry_run` / `pruned` / `kept` plus per-source `kept` /
  `pruned` / `pruned_ids` (newest-first, like the
  listings). No schema change, still version 6.
- API (version 0.21.0): `POST /pipeline-runs/prune`
  (200; body `{"keep_per_source": 10, "dry_run": false}`,
  both optional; an empty body prunes with the default
  keep of 10). 422 when `keep_per_source` is not a
  positive integer or `dry_run` is not a boolean.
  `pharmaflow_pipeline_runs_total` on `/metrics` drops
  to the kept count because it derives from
  `count_pipeline_runs`.
- CLI: `pipeline-runs-prune --db <file>
  [--keep-per-source N] [--dry-run] [--json]` prints
  the prune report (human lines per source with pruned
  ids, or the report as JSON); `--dry-run` prints
  "Would prune" and deletes nothing. Exit 2 on a
  missing DB or a non-positive keep.
- Docs: `docs/OBSERVABILITY.md` gained a retention
  section; README updated (M27 section, layout, test
  count).

### Evidence: EXECUTED (`tests/test_m27.py`, 10 tests)

- Store: empty store prunes nothing; 5 run-daily runs
  pruned to the newest 2 (pruned ids 3, 2, 1, kept 5,
  4); two sources pruned to 1 each (latest per source
  kept, listing `[5, 3]`); dry run reports the same
  numbers twice and deletes nothing; keep 0 / -1 /
  non-integer / boolean raise `ValueError` and delete
  nothing; keep 500 clamps to 100.
- Real runs, both paths: `run_daily` twice plus
  `run_task_path` once on the sample data, prune
  keep=1 leaves the task-path run and the newer
  run-daily run, latest is the task-path run, and a
  further recorded run takes id 4 with the count back
  to 3.
- API: prune 200 with the report, listing `[3, 2]`
  with sources task-path then run-daily, latest still
  run #3, `/metrics` carries
  `pharmaflow_pipeline_runs_total 2` and the
  `source="task-path"` gauge, and a second app
  instance on the same DB serves the pruned history;
  bad keeps and a non-boolean dry run are 422 and
  delete nothing; an empty body prunes with the
  default keep.
- CLI: dry run prints `Would prune 1 pipeline run(s)`
  with `run-daily: kept 1, pruned 1 (#1)` and deletes
  nothing; the real `--json` prune reports pruned ids
  `[1]` and the listing afterwards is `[3, 2]`; a
  missing DB and keep 0 exit 2.
- Live check beyond the tests: real CLI `run-daily`
  twice then `run-task-path` on one database (runs
  #1/#2 run-daily, #3 task-path, all succeeded);
  `pipeline-runs-prune --dry-run --keep-per-source 1`
  reported `Would prune 1` (`run-daily: kept 1,
  pruned 1 (#1)`); the real prune deleted #1 and the
  listing showed `[3, 2]`; a real uvicorn server
  served `/pipeline-runs` (`[(3, 'task-path'), (2,
  'run-daily')]`), `/pipeline-runs/latest` (run #3,
  task-path, succeeded), `/metrics`
  (`pharmaflow_pipeline_runs_total 2`,
  `pharmaflow_pipeline_succeeded{...,source="task-path"} 1`),
  OpenAPI version 0.21.0, a POST prune dry run
  (`pruned 0, kept 2`), and a POST prune with keep 0
  returned 422.
- **Tests: 269 passed** (259 previous, all still green,
  plus 10 M27). One M25 assertion updated for the new
  API version (0.20.0 to 0.21.0); no behaviour changed,
  only the version constant. No schema version change.

### Still NOT done (stated plainly)

- Retention covers the `pipeline_runs` table only.
  The other append-only histories
  (`stream_consumption_runs`, `dead_letters`,
  `dead_letter_replays`,
  `dead_letter_replay_outcomes`) still grow without
  bound; the same per-group keep-newest policy would
  apply to them, starting with stream consumption.
  **M28 candidate below.**
- A prune deletes history permanently: there is no
  archive/export step, so an operator who wants the
  old rows should copy the database file first.
- The Postgres store does not persist pipeline runs
  (unchanged; its path is code-only and unverified).

## Acceptance check (foundation slice)

- [x] Valid import persists inventory by SKU
- [x] Invalid rows quarantined with reasons (required / type / business_rule)
- [x] Duplicate file re-import is a no-op; duplicate rows skipped
- [x] Reconciliation detects shrinkage, count drift, missing SKU, overselling
- [x] Low-stock and expiry (30 days or less / expired) alerts
- [x] Partial failure: good rows after bad rows are still imported
- [x] Prometheus text metrics; append-only audit log
- [x] FastAPI skeleton code-complete (M1). **Superseded in M5: installed, wired to SQLite, run live under uvicorn, and covered by TestClient tests.**

## Acceptance check (M2: persistence)

- [x] SQLite store persists file hashes / inventory / sales / quarantine / audit across close+reopen (new store instance, same DB file)
- [x] Duplicate-file idempotency across "restarts": second ingest reports `already_imported`, inventory counts unchanged
- [x] Row-level dedupe also persists across restarts (re-exported duplicate row skipped)
- [x] Quarantine + audit rows persist and are queryable (by row number, source file, action)
- [x] Schema creation idempotent: re-running `_init_schema` and reopening the DB do not fail or duplicate the version row
- [ ] Postgres store executed against a real server. **Not done, no server available** (code + migration prepared, see below)

## Acceptance check (M3: transforms + orchestration)

- [x] DuckDB analytics executed; figures hand-verified from the CSVs and asserted exactly in tests
- [x] dbt installed (one attempt), seeded from sample CSVs, `dbt run` PASS=3 and `dbt test` PASS=8. That followed fixing the source schema (`raw` to `main`). Re-run green 2026-10-28.
- [x] Same transformation SQL executed without dbt via `pharmaflow/transform.py`, with schema checks that demonstrably fail on bad data
- [x] Pipeline task logic in importable callables; DAG wires them (DAG not executed, no Airflow server)
- [x] Local runner executes tasks in DAG order with retries; exhausted task aborts pipeline, downstream skipped and not executed
- [x] Recovery: failed run for a date, re-run of the same date completes with inventory counts unchanged (5/3/0 to 5/3/0)
- [x] All 22 previous tests still pass (35 total)

## Acceptance check (M4: streaming, file-log broker)

- [x] Produce to consume applies StockReceived / SaleRecorded / InventoryAdjusted and updates inventory correctly (90 / 45 in tests; 90 / 48 in the CLI demo)
- [x] Crash after applying events but before offset commit: redelivery deduped by event id; final inventory equals the exactly-once outcome, no duplicate sales rows
- [x] Poison events (schema-invalid, unknown type, unknown SKU) go to the DLQ topic with errors plus source coordinates; offset still commits; later valid events processed
- [x] Two consumer groups progress independently (separate offsets and lag)
- [x] Partition/offset bookkeeping: deterministic key partitioning, gapless monotonic per-partition offsets, offsets never rewind, lag = sum of (end minus committed), state survives broker restart
- [x] All 35 previous tests still pass (45 total)
- [ ] Real Kafka/Redpanda path executed. **Not done, no Docker/broker available** (`KafkaBroker` adapter + compose service + runbook prepared, explicitly unverified)

## Acceptance check (M5: serving)

- [x] FastAPI + uvicorn + httpx + python-multipart installed in `.venv` (versions recorded above)
- [x] API wired to `SqliteStore` via `PHARMAFLOW_DB`; endpoints serve real persisted state (second app instance on same DB reads inventory back)
- [x] `POST /imports` uploads CSV bytes; duplicate POST is idempotent through the API
- [x] `/metrics` exposes the ingestion counters; `/alerts`, `/reconciliation`, `/data-quality` verified against sample data
- [x] Live uvicorn run with curl evidence; 9 TestClient tests green
- [ ] Deployed API. **Not done** (no deployment target/credentials; local serving only)

## Acceptance check (M6: benchmarks / CI / infra review)

- [x] Benchmark script generates seeded 1k/10k/50k datasets and times ingestion, dedupe re-import, reconciliation, DuckDB analytics
- [x] `benchmarks/RESULTS.md` committed with machine/Python/library conditions and actual measured numbers, labelled local single-machine, NOT production scale. A reproduction run (2026-10-28) is now recorded alongside the M6 and M7 runs.
- [x] Benchmark correctness asserted in pytest (counts only, no timing asserts)
- [x] CI workflow installs full dev deps and runs pytest; dbt job added (seed/run/test); YAML validated locally with pyyaml
- [ ] CI workflow executed on GitHub. **Not done.** The workflow file is not on the public branch (checked 2026-10-28). Commands re-run locally instead: dbt PASS=2/3/8.
- [x] Terraform reviewed for consistency with the running architecture; obvious drift fixed
- [ ] Terraform fmt/validate/plan/apply. **Not done, no terraform binary / no cloud account** (explicitly unvalidated)
- [x] All 45 previous tests still pass (57 total)

## Acceptance check (M7: bulk-load analytics)

- [x] Bottleneck profiled and split recorded (load about 59.2s of which about 58.9s row-by-row INSERTs; SQL about 0.07s; materialisation about 0.27s at 50k)
- [x] Bulk load implemented (DuckDB appender; raw SQLite streaming for `SqliteStore`); analytics SQL + outputs unchanged
- [x] Correctness gate: old vs new loader produce identical full reports (sample via SQLite + in-memory; generated 5k dataset)
- [x] Full benchmark re-run; RESULTS.md keeps M6 before (369a432) and M7 after side by side: 50k analytics 61.610s to 0.490s in the M7 run (0.868s on the 2026-10-28 reproduction run)
- [x] All 57 previous tests still pass (60 total)

## Known limitations

- **Postgres path is code only, NOT executed:** `pharmaflow/postgres_store.py`
  (guarded psycopg import) plus `db/migrations/001_initial_schema.sql` plus
  docker-compose mount are prepared and aligned with the SQLite schema, but
  no Postgres server / Docker exists in this environment, so none of it has
  been run. See `docs/POSTGRES.md` for the bring-up/verification checklist.
- No Docker in the current build environment, so docker-compose is untested locally.
- **Airflow DAG not executed** (no Airflow installed/server): only the
  callables it wires were run, via the local runner. Airflow retry/backfill
  *declarations* in the DAG mirror the runner's tested semantics.
  Airflow-executed runs are not recorded in pipeline-run history.
- Metrics counters are durable since M10: `/metrics` and the CLI
  ingest print derive them from the recorded imports + audit trail,
  so a fresh process on the same database serves the same numbers.
  The per-process session counters still exist in-memory (ingestion
  increments them; foundation tests assert them) but nothing
  user-facing reads them. Imports, quarantine, and audit are the
  persisted record, and the DQ report totals equal the durable
  counters by construction.
- Analytics category is *derived* from product names (no source category
  column); sales velocity uses the observed sales window (2 days in the
  sample data). Both definitions are documented in `analytics.py` and
  would need revisiting with real, longer sales history.
- dbt/DuckDB work ran in a local `.venv` (system pip is PEP 668
  externally managed); CI now *defines* a dbt job but the workflow has
  not executed on GitHub (the file is not on the public branch; see the
  audit note at the top of this file).
- **Benchmarks are local single-machine, single-run figures** (see
  `benchmarks/RESULTS.md` for conditions). Since M7 the DuckDB
  analytics number uses the appender bulk load (50k: 0.490s in the M7
  run, 0.868s in the 2026-10-28 reproduction run, vs the
  M6 row-by-row loader's 61.610s, kept in RESULTS.md as "before").
  No figure here says anything about production scale.
- API metrics counters are durable since M10 (derived from the
  store's recorded imports + audit); a fresh API process serves the
  same counters. The DQ endpoint (derived from persisted imports)
  agrees with them by construction.
- Grafana/Prometheus dashboards are still compose declarations only
  (no Docker here); observability verification is the `/metrics`
  endpoint plus DQ report, not a dashboard.
- **Streaming real-broker path is code only, NOT executed:** `KafkaBroker`
  (guarded kafka-python import; its group/offset methods are stubs.
  Real Kafka consumption is group-based polling and the adapter will
  need the most work there) plus the docker-compose `redpanda` service plus
  `docs/STREAMING_RUNBOOK.md` are prepared, but no broker exists here,
  so nothing about Redpanda/Kafka behaviour is claimed. Only the
  `FileLogBroker` semantics are tested. The file log is single-process
  in practice (offsets read-modify-write per consume run; no concurrent
  consumer support is claimed) and fsync-per-record is a durability
  choice, not a performance one. No throughput benchmarks are claimed
  for streaming.
- No cloud deployment, no real pharmacy users, no real data of any kind.

## Roadmap

- **M1: Foundation + vertical slice (done, 2026-10-22).**
- **M2: Persistence + data quality reporting (done for the SQLite path, 2026-10-22):**
  durable SQLite store behind the store protocol, cross-restart idempotency,
  DQ report per import. **Postgres = next:** bring up `PostgresStore` against
  a real server (docker-compose), run the persistence test scenarios against
  it, and only then mark it verified.
- **M3: Orchestration + transforms (done, 2026-10-22):** DuckDB analytics
  executed with hand-verified figures; dbt seed/run/test green on DuckDB
  (re-run green 2026-10-28); same SQL executed via `transform.py`; local daily-pipeline runner with
  retry/abort and same-date recovery proven by tests.
- **M4: Streaming (done for the file-log broker, 2026-10-22):** event
  schemas reusing batch validation, at-least-once delivery with an
  idempotent consumer (event-id dedupe), DLQ for poison events,
  independent consumer groups. All executed and tested against
  `FileLogBroker`. **Real Redpanda/Kafka = unverified:** adapter,
  compose service, and runbook prepared; execution waits on a Docker
  environment (see `docs/STREAMING_RUNBOOK.md` checklist).
- **M5: Infrastructure (partially done, 2026-10-22):** FastAPI serving
  verified against SQLite; Terraform skeleton reviewed for consistency
  (Postgres 16 + container service variables/outputs) but **unapplied
  and unvalidated**. No terraform binary, no cloud account, no
  `terraform plan` in CI until a push exists.
- **M6: Observability + hardening (partially done, 2026-10-22):**
  benchmarks with documented conditions executed and committed
  (`benchmarks/RESULTS.md`, plus a reproduction run recorded
  2026-10-28); `/metrics` verified through the API; CI
  extended with full dev deps + a dbt job (YAML validated, commands
  re-run locally, workflow itself not run on GitHub and not present
  on the public branch). Prometheus/Grafana
  dashboards remain compose-only (no Docker).
- **M7: Analytics bulk load (done, 2026-10-23):** profiled the M6
  bottleneck (row-by-row DuckDB INSERTs, about 58.9s of the about 59.2s load at
  50k; SQL about 0.07s), replaced the loader with DuckDB's appender bulk
  load (raw SQLite streaming for `SqliteStore`), gated on old-vs-new
  identical results (`tests/test_m7.py`), and re-benchmarked:
  50k analytics **61.610s to 0.490s (125.7x)** in the M7 run
  (0.868s, 71.0x, on the 2026-10-28 reproduction run); 60 tests green.
- **M8: Observability (done, 2026-10-26):** streaming lag + DLQ
  gauges in Prometheus text derived from the broker's own offsets,
  per-task pipeline gauges from `PipelineResult`, `stream-metrics`
  CLI, optional streaming gauges on `GET /metrics`, `docs/OBSERVABILITY.md`;
  67 tests green. No Prometheus/Grafana run yet; pipeline runs not persisted
  (superseded by M9, which persists them).
- **M9: Durable run history (done, 2026-10-28):** `run_daily`
  appends every completed run (success or failure, including
  same-date re-runs) to a `pipeline_runs` table (schema v2, additive
  migration from v1 tested); `GET /pipeline-runs[/latest]`,
  `pipeline-runs` CLI, and logical-date-labelled pipeline gauges on
  `/metrics` serve the stored history; 76 tests green. Airflow-executed
  runs are not recorded; the Postgres store does not persist runs.
- **M10: Durable counters (done, 2026-10-30):** ingestion counters
  derived at read time from recorded imports + audit trail
  (`durable_metrics`); `GET /metrics` (API 0.5.0) and the CLI ingest
  print serve them, so a fresh process on the same database serves
  the same numbers (each file counted once; duplicate re-imports
  raise `files_already_imported` only). Verified by 6 new tests plus
  live CLI (two processes) and uvicorn restart checks; 82 tests green.
  Streaming-consumed events do not change these counters; Postgres
  path still code-only.
- **M11: Durable stream-consumption history (done, 2026-11-02):**
  completed `stream-consume` runs appended to a
  `stream_consumption_runs` table (schema v3, additive v2 to v3
  migration tested); `GET /stream-consumption[/latest]`,
  `stream-consumption` CLI, and per-group summed consumption gauges
  on `/metrics` (API 0.6.0) serve the stored history; 91 tests green.
  Crash-interrupted runs are never recorded; the Postgres store does
  not persist consumption runs.
- **M12: Durable dead-letter history (done, 2026-11-04):**
  each poison event a completed `stream-consume` run dead-letters
  appended to a `dead_letters` table (schema v4, additive v3 to v4
  migration tested) with errors plus source topic/partition/offset;
  `GET /dead-letters[/latest]`, `dead-letters` CLI, and per-group
  `pharmaflow_dead_letters_total` gauges on `/metrics` (API 0.7.0)
  serve the stored history; 101 tests green. Crash-interrupted runs
  record nothing; replay is now M13 (below).
- **M13: Dead-letter replay (done, 2026-11-06):** a recorded dead
  letter can be corrected and re-published with its original event
  id (`dead-letter-replay` CLI, `POST
  /dead-letters/{id}/replay`), validated through the same
  `parse_event` rules, recorded in a `dead_letter_replays` table
  (schema v5, additive v4 to v5 migration tested); `GET
  /dead-letter-replays[/latest]`, `dead-letter-replays` CLI, and
  per-group `pharmaflow_dead_letter_replays_total` gauges on
  `/metrics` (API 0.8.0) serve the stored history; 114 tests green.
  Double replay is deduped by event id at consume time; a replayed
  event that still fails at apply time is dead-lettered again as a
  new row. The Postgres store does not persist replays.
- **M14: Replay outcome linkage (done, 2026-11-09):** the next
  completed consume run's disposition of each re-published record
  is recorded per (replay, group) in a
  `dead_letter_replay_outcomes` table (schema v6, additive v5 to v6
  migration tested) — applied, duplicate, or dead-lettered again,
  with the new dead-letter row id when applicable and the
  consumption run id; `GET /replay-outcomes[/latest]`, `GET
  /dead-letter-replays/{replay_id}` (replay with outcomes
  embedded), `replay-outcomes` CLI, and per-group, per-outcome
  `pharmaflow_dead_letter_replay_outcomes_total` gauges on
  `/metrics` (API 0.9.0) serve the stored history; 126 tests green.
  A replay with no outcome row has not been consumed yet
  (pending). The Postgres store does not persist outcomes.
- **M15: Outcome status on the replay listing (done, 2026-11-11):**
  every replay response carries `outcome` — the latest outcome
  for the replay's own group, or `"pending"` — derived at read
  time from the M14 outcome table in one query for the whole
  listing (`latest_outcomes_for_replays`); `GET
  /dead-letter-replays` accepts `?outcome=` and the CLI
  `--outcome` to filter to one status (API 0.10.0); no schema
  change, still version 6; 136 tests green. The dead-letter
  listing now says whether a dead letter has been replayed — that
  is M16 below.
- **M16: Replay status on the dead-letter listing (done, 2026-11-13):**
  every dead-letter response carries `replay_status`
  (`"replayed"` / `"not_replayed"` for the letter's own group) and
  `latest_replay_id`, derived at read time from the M13 replay
  table in one query for the whole listing
  (`latest_replays_for_dead_letters`); `GET /dead-letters`
  accepts `?replay_status=` and the CLI `--replay-status` to
  filter to one status (API 0.11.0); no schema change, still
  version 6; 145 tests green. The listing still does not say
  whether the replay worked — that is M17 below.
- **M17: Replay outcome on the dead-letter listing (done,
  2026-11-16):** every dead-letter response carries
  `replay_outcome` (`"not_replayed"` / `"pending"` /
  `"applied"` / `"duplicate"` / `"dead_lettered"` — the latest
  replay's latest outcome for the letter's own group), derived at
  read time from the M13 replay and M14 outcome tables in the same
  two one-query lookups M15/M16 already use
  (`latest_replay_outcomes_for_dead_letters`); `GET /dead-letters`
  accepts `?replay_outcome=` and the CLI `--replay-outcome` to
  filter to one outcome, composing with the M16 filter
  (API 0.12.0); no schema change, still version 6; 156 tests green.
  The listing still has no aggregate view — that is M18 below.
- **M18: Dead-letter queue summary (done, 2026-11-18):** per-group
  counts of recorded dead letters by replay outcome (`total` plus
  `not_replayed` / `pending` / `applied` / `duplicate` /
  `dead_lettered`, zeros included), derived at read time from the
  M12/M13/M14 tables in a single query
  (`dead_letter_queue_summary`); `GET /dead-letter-summary`
  (optional `?group=`), `dead-letter-summary` CLI, and
  `pharmaflow_dead_letters_by_outcome_total` gauges on `/metrics`
  (API 0.13.0); no schema change, still version 6; 167 tests green.
  The summary counts recorded letters only — that is the M19
  item below.
- **M19: Dead-letter queue aging (done, 2026-11-20):** each
  summary row also carries `oldest_unresolved_at` and
  `oldest_unresolved_age_seconds` — the recorded time and age of
  the group's oldest letter still awaiting a fix (`not_replayed`
  or `pending`; a `dead_lettered` letter does not count, its new
  dead letter is the unresolved one), null when the group has
  none — derived by a second aggregate query over the same
  classification; `GET /dead-letter-summary` and the
  `dead-letter-summary` CLI carry both fields, and `/metrics`
  renders `pharmaflow_dead_letter_oldest_unresolved_age_seconds`
  per group with an unresolved letter (API 0.14.0); no schema
  change, still version 6; 179 tests green. The summary still
  cannot replay the oldest letter by itself — that is the M20
  item below.
- **M20: Oldest-first replay (done, 2026-11-23):** a group's
  oldest recorded dead letter with no replay for its own group
  yet can be replayed without knowing its record id
  (`dead-letter-replay-oldest` CLI, `POST
  /dead-letters/replay-oldest`, API 0.15.0), so an operator can
  work the queue in age order; a pending letter already has a
  replay in flight and is skipped, and a dead-lettered-again
  letter is superseded by the new dead letter its failed replay
  produced. Selection is one query over the M12/M13 tables
  (`oldest_unreplayed_dead_letter`); the replay itself is the
  same M13 re-publish, validated through the same `parse_event`
  rules. No schema change, still version 6; 191 tests green.
  The queue order within a group is fixed at oldest first.
- **M21: Oldest-first replay preview (done, 2026-11-25):** the
  dry run for M20 (`dead-letter-replay-oldest --dry-run`,
  `POST /dead-letters/replay-oldest/preview`, API 0.16.0)
  shows which letter replay-oldest would replay and what the
  corrected payload would look like, publishing and recording
  nothing; a still-invalid fix returns a preview with `valid`
  false instead of failing. Preview and replay share one
  preparation path (`_prepare_replay`), so a valid preview's
  payload is exactly what the replay publishes. No schema
  change, still version 6; 202 tests green. Previewing a
  replay by explicit record id is M22 below.
- **M22: Replay preview by record id (done, 2026-11-27):**
  the M21 dry run extended to an explicit dead-letter id
  (`dead-letter-replay --dry-run`, `POST
  /dead-letters/{id}/replay/preview`, API 0.17.0), so any
  recorded letter can be checked before replay, not only
  the oldest; no candidate selection, so a letter with a
  replay already in flight still previews. Preview assembly
  is shared with M21 (`_build_preview`) on the same
  `_prepare_replay` path. No schema change, still version 6;
  214 tests green. There is still no batch replay — that is
  M23 below.
- **M23: Batch replay of payload-valid letters (done,
  2026-11-30):** the no-judgment queue sweep
  (`dead-letter-replay-batch` CLI with `--json`, `POST
  /dead-letters/replay-batch`, API 0.18.0): examines a group's
  unreplayed letters oldest first (same `not_replayed`
  classification and order as M20, via the new
  `unreplayed_dead_letters` store query), capped at a limit on
  letters examined (default 20, clamped to 100), and
  re-publishes each whose payload already passes the M22
  preview test with no corrections, through the same publish
  and recording path as M13. Letters needing corrections are
  skipped and reported with their validation errors; a letter
  that cannot be read back from the broker is skipped with
  that error, so one bad letter never aborts the batch. No
  corrections accepted; an empty queue is an empty report, not
  an error. No schema change, still version 6; 224 tests
  green. The batch still cannot apply corrections — that stays
  a single replay by design.
- **M24: Batch replay preview (done, 2026-12-02):** the dry
  run for M23 (`dead-letter-replay-batch --dry-run`, `POST
  /dead-letters/replay-batch/preview`, API 0.19.0): examines
  the same unreplayed letters in the same order under the
  same limit through a shared examination path
  (`_examine_batch_letters`), and reports each as
  `would_replay` (with the exact payload a real batch would
  publish) or `would_skip` (with the same errors), publishing
  and recording nothing. No schema change, still version 6;
  233 tests green.
- **M25: Task-path pipeline-run recording (done, 2026-12-04):**
  runs executed through the Airflow-wired task wrappers are
  recorded into one task-path run row per logical date
  (`run-task-path` CLI, API 0.20.0 with a `source` field
  and gauge label), so Airflow-executed runs are visible in
  the same history `run_daily` appends to; tested at the
  callable level, no Airflow server run claimed. No schema
  change, still version 6; 251 tests green.
- **M26: Transform re-run idempotence (done,
  2026-12-07):** the warehouse cleanup in
  `run_transform` drops each existing object by its
  catalogued kind (one `information_schema.tables`
  lookup per name, dependency order), so re-running a
  completed pipeline over the same warehouse file
  succeeds in both `run_daily` and the task path
  instead of failing at transform with a DuckDB
  view/table catalog error; a warehouse with swapped
  view/table kinds rebuilds the same way, and bad data
  still fails on the re-run. No schema change, still
  version 6; no API change, still version 0.20.0; 259
  tests green.
- **M27: Pipeline-run retention (done,
  2026-12-09):** `prune_pipeline_runs` keeps the
  newest `keep_per_source` runs of each source
  (`run-daily` / `task-path`, default 10, max 100)
  and deletes the rest, exposed through the
  `pipeline-runs-prune` CLI (with `--dry-run`) and
  `POST /pipeline-runs/prune` (API 0.21.0); the latest
  run of every source is kept by construction, so the
  prune can never remove the run `/pipeline-runs/latest`
  serves or the `/metrics` gauges are labelled with.
  No schema change, still version 6; 269 tests green.

## Next actionable task

Still waiting on a Docker/server environment, unchanged: (1) Postgres:
apply `db/migrations/001_initial_schema.sql` and run the M2 persistence
scenarios against `PostgresStore`; (2) real Redpanda: the
`docs/STREAMING_RUNBOOK.md` checklist. Needs no new infrastructure:
(a) push to GitHub so the CI workflow (incl. the dbt job) actually
runs — the workflow file is still absent from the public branch
(verified 2026-10-28; the GitHub App lacks workflows permission, so
it needs a permission grant or a web-UI upload by Franklin). M8
through M22 are on GitHub (remote head 968e497a, pushed
2026-11-28 in a live turn after the detached-run attempts of
2026-11-13 through 2026-11-27 died on service restarts; see
PORTFOLIO_STATUS.md). M23+M24+M25+M26 are the next push (M23 was
attempted three times 2026-11-30 and M23+M24 three times
2026-12-02; each attempt died on a service restart with
the remote head re-verified still 968e497a after each and
no approval card pending, so the push needs a live turn).
On 2026-12-04 the M23+M24+M25 push could not be attempted:
the pre-push remote-head verification died on three
service restarts before returning, so the remote head is
unverified this session (last confirmed 968e497a on
2026-11-28) and the sync record is unchanged; the push
still needs a live turn. On 2026-12-07 the M23+M24+M25+M26
push was attempted three times (84 files, manifest
pharmaflow-manifest-2026-12-07.bin): the remote head was
re-verified at 968e497a and three unchanged files
spot-checked by blob SHA with no divergence, but two
foreground attempts died on service restarts and a
backgrounded third attempt reached an approval card
(connector-attempt-b8e93d35c51df6565805bb1edee038efd6e43bdf713752c20560011e2274049a)
that stayed ungranted in the detached run; the remote head
was re-verified still 968e497a afterwards and the sync
record is unchanged. The push still needs a live turn.
(b) **M25 done (2026-12-04):** task-path pipeline-run
recording (see STATUS.md M25 section); an actual Airflow
server run remains unclaimed (no Airflow in this
environment).
(c) **M16 done (2026-11-13):** replay status on the
dead-letter listing (see STATUS.md M16 section).
(d) **M17 done (2026-11-16):** replay outcome on the
dead-letter listing (see STATUS.md M17 section).
(e) **M18 done (2026-11-18):** dead-letter queue summary (see
STATUS.md M18 section).
(f) **M19 done (2026-11-20):** dead-letter queue aging (see
STATUS.md M19 section).
(g) **M20 done (2026-11-23):** oldest-first replay (see STATUS.md M20 section).
(h) **M21 done (2026-11-25):** oldest-first replay preview (see STATUS.md M21 section).
(i) **M22 done (2026-11-27):** replay preview by record id (see STATUS.md M22 section).
(j) **M23 done (2026-11-30):** batch replay of payload-valid letters (see STATUS.md M23 section).
(k) **M24 done (2026-12-02):** batch replay preview (see STATUS.md M24 section).
(l) **M25 done (2026-12-04):** task-path pipeline-run recording (see STATUS.md M25 section).
(m) **M26 done (2026-12-07):** transform re-run idempotence (see STATUS.md M26 section); backfill re-runs of a completed date now complete in both paths.
(n) **M27 done (2026-12-09):** pipeline-run retention (see STATUS.md M27 section); old runs prune per source while the latest run per source is always kept.
(o) **M28 candidate — stream-consumption retention:** the `stream_consumption_runs` table grows without bound like `pipeline_runs` did; apply the same keep-newest policy per consumer group, exposed via CLI + API, with tests.
(Done in M19: dead-letter queue aging. Done in M18: dead-letter queue summary. Done in M15: outcome status on the replay listing. Done in M14:
replay outcome linkage. Done in M13: dead-letter replay. Done in M12: durable dead-letter history. Done in M11: durable
stream-consumption history. Done in M10:
durable ingestion counters. Done in M9: durable pipeline-run
history. Done in M8: pipeline/streaming metrics: consumer lag and
DLQ count in Prometheus text from the broker's own offsets, plus
per-task pipeline gauges. Done in M7: the bulk-load fix for
`analytics._load_into_duckdb`. 61.610s to 0.490s at 50k in the M7
run, 0.868s on reproduction. Benchmarks re-run, RESULTS.md updated.)
