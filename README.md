# PharmaFlow

PharmaFlow is an inventory and operations data platform for a small
pharmacy. It answers four questions from the records a shop already
keeps: what is on the shelf, what was sold, what is about to expire,
and which rows in an import cannot be trusted. Ingestion is
idempotent, invalid rows are quarantined with reasons instead of
dropped, and every row keeps its lineage back to the file it came
from.

My father ran a small pharmacy in Lagos. During COVID, foot traffic
fell and customers stayed away, while the operation still ran
largely on paper ledgers, spreadsheets, and whoever was available to
make a delivery. The problem was records. When the count in the book
and the count on the shelf disagree, every decision after that is a
guess. PharmaFlow is the system a shop like his could have used to
keep those counts straight.

> **Scope, stated plainly:** inventory and operations only. No
> patient, prescription, or customer data, ever. All sample data is
> synthetic. No regulatory or compliance claims are made. This is a
> portfolio project under active development. It is not a deployed
> product and no real pharmacy uses it.

## Quick start

The ingestion core uses only the Python standard library. Install
the extra packages only for the API, analytics, and tests.

```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt -r requirements-dev.txt
```

Ingest the sample data into a durable SQLite store, then run the
analytics and the daily pipeline:

```bash
.venv/bin/python -m pharmaflow ingest sample_data/inventory.csv sample_data/sales.csv --db pharmaflow.db --today 2026-10-22
.venv/bin/python -m pharmaflow analytics --db pharmaflow.db --today 2026-10-22
#   Total inventory value: 943.60. Value at risk (expired plus expiring within 30 days): 295.50.
.venv/bin/python -m pharmaflow run-daily --db pharmaflow.db --data-dir sample_data --date 2026-10-22
#   Ingest, transform, and report all succeed. The run is recorded; list it with:
.venv/bin/python -m pharmaflow pipeline-runs --db pharmaflow.db
.venv/bin/python -m pytest -q
#   259 passed
```

Serve the same store over HTTP:

```bash
PHARMAFLOW_DB=pharmaflow.db .venv/bin/python -m uvicorn api.app:app --port 8000
curl -F file=@sample_data/inventory.csv localhost:8000/imports   # rows_valid=5
curl localhost:8000/inventory                                    # the same 5 SKUs, read back from SQLite
curl -F file=@sample_data/inventory.csv localhost:8000/imports   # already_imported=true
curl "localhost:8000/alerts?today=2026-10-22"                    # MED-002 low_stock, MED-005 expired
curl localhost:8000/metrics
curl localhost:8000/pipeline-runs/latest
```

## Status at a glance

Full evidence, with commands and counts, is in [STATUS.md](STATUS.md).
The design is in [ARCHITECTURE.md](ARCHITECTURE.md).

| Component | Status | Evidence |
|---|---|---|
| CSV ingestion, validation, quarantine, reconciliation, alerts | Verified locally | 269 pytest tests pass; CLI runs above |
| SQLite persistence and idempotency | Verified locally | Tests plus two-process CLI runs in STATUS.md |
| DuckDB analytics and dbt transforms | Verified locally | Hand-checked figures; `dbt seed/run/test` green (PASS=2/3/8), re-run 2026-10-28 |
| Daily pipeline runner and run history | Verified locally | `run-daily` and `run-task-path` record runs in SQLite (schema v2); API and CLI serve the history, task-path rows marked `source=task-path` |
| Event streaming on the file-log broker | Verified locally | Crash and redelivery tests pass; lag and DLQ gauges served from broker offsets; dead-letter history recorded in SQLite (M12) |
| FastAPI serving | Verified locally | Live uvicorn run plus 9 TestClient tests |
| Real Kafka/Redpanda broker | Not run | Adapter, compose service, and runbook are preparation only |
| Postgres store | Not run | Code and migration written; no live server has been used |
| Airflow DAG | Not run | DAG wires the task callables; no Airflow server has run it, and Airflow runs are not recorded |
| Terraform | Reviewed, unapplied, unvalidated | No terraform binary or cloud account; nothing planned or applied |
| CI workflow | Exists locally only | YAML validated; the workflow file is not on the public GitHub branch and has never run |
| Prometheus/Grafana | Compose declarations only | No scraper or dashboard has run; `/metrics` serves the exposition format |
| Deployment and real users | None | Local runs only; no real pharmacy data |

## Benchmarks

`benchmarks/run_benchmarks.py` generates deterministic synthetic
CSVs (seed 42) at 1k, 10k, and 50k rows and times ingestion, dedupe
re-import, reconciliation, and DuckDB analytics against the SQLite
store. Full tables and conditions are in
[benchmarks/RESULTS.md](benchmarks/RESULTS.md).

The headline result is the DuckDB analytics fix in M7. The old
row-by-row loader took 61.610s at 50k rows. The bulk load with
DuckDB's appender took 0.490s in the M7 run. A reproduction run on
2026-10-28 measured 0.868s at 50k rows, so the exact figure varies
between single runs. Both runs put 50k analytics under one second,
down from about 62 seconds. Ingestion at 50k measured 6,993 rows/s
in the M7 run and 4,481 rows/s in the reproduction run. These are
local, single-machine, single-run figures on synthetic data. They
are not production performance, and timing is never asserted in
tests.

## What is built

### Ingestion core (M1 and M2)

CSV ingestion for inventory and sales with a defined schema.
Validation covers required fields, types, and business rules, and
every failure becomes a structured error with row, field, code, and
message. Invalid rows go to quarantine with their reasons. File
SHA-256 makes re-importing the same file a no-op, and per-row
hashes skip duplicate rows across files. A bad row in the middle of
a file does not lose the good rows around it. Reconciliation
compares expected and actual counts and reports typed
discrepancies: shrinkage, count drift, missing SKU, unexpected SKU,
and overselling. Alerts cover low stock and expiry within 30 days
or past expiry. An append-only audit log records imports and
skipped duplicates, and counters render in Prometheus text format.

The durable store is `SqliteStore` (stdlib `sqlite3`). It persists
file hashes, inventory, sales, quarantine, audit entries, and
pipeline runs across process restarts, with idempotent schema
creation. Ingestion runs against a store protocol, so the in-memory
store remains for fast unit tests. A data-quality report is derived
from the persisted imports: rows in, valid, quarantined, duplicate
rate, and a quarantine reason breakdown.

The Postgres path is code only and has not run. `pharmaflow/postgres_store.py`
implements the same store interface, aligned with the migration in
`db/migrations/001_initial_schema.sql` and the compose `postgres`
service. No Postgres server is available in this environment. See
[docs/POSTGRES.md](docs/POSTGRES.md) for the bring-up checklist.

### Analytics, transforms, and orchestration (M3)

`pharmaflow/analytics.py` loads the SQLite store into DuckDB and
aggregates in SQL: inventory valuation by derived category (the
source data has no category column, so category is derived from the
product name by documented rules), sales velocity and days of stock
per SKU, and expiry risk by days-to-expiry bucket. Test expectations
are hand-computed from the sample CSVs: total inventory value
943.60, value at risk 295.50.

Transforms run two ways over the same SQL files in `dbt/models/`.
Real dbt runs against DuckDB (`dbt seed/run/test`, PASS=2/3/8, run
again green on 2026-10-28). `pharmaflow/transform.py` executes the
same model SQL through DuckDB with the same schema checks, and the
local pipeline runner uses that path so it does not depend on dbt
being installed.

Orchestration puts the task logic in importable callables in
`pharmaflow/orchestration.py` (`ingest_task`, `transform_task`,
`report_task`). The Airflow DAG only wires those callables. The
local `run-daily` runner executes them in order with retries: a
task that exhausts its retries aborts the pipeline and downstream
tasks are skipped, not run. Re-running a failed date completes
without duplicating inventory, because file and row hash
idempotency makes the re-run safe. The Airflow DAG itself has not
run. No Airflow server exists here.

### Event streaming (M4)

No Docker exists in this environment, so no real Kafka or Redpanda
broker can run here. Streaming is built against a broker abstraction
with two implementations. `FileLogBroker` is the tested path: a
durable append-only event log on disk, with topics, partitions
(`sha256(sku) % 4`), per-group committed offsets, and lag computed
from those offsets. `KafkaBroker` is an adapter over the same
interface. It has never connected to a broker, and its group and
offset methods are stubs. A Redpanda service in `docker-compose.yml`
and a runbook in
[docs/STREAMING_RUNBOOK.md](docs/STREAMING_RUNBOOK.md) prepare the
real-broker path. Nothing about that path is claimed as executed.

Events are `StockReceived`, `SaleRecorded`, and
`InventoryAdjusted`, validated with the same rules as batch
ingestion. The consumer is idempotent: an event-id dedupe table in
the SQLite store is written during application, before offsets
commit. The crash test proves the scope of that claim. A consumer
applies 2 of 4 events and crashes before any offset commit. After
restart, all 4 events are redelivered, the 2 already applied are
deduped, and a redelivered sale does not decrement stock twice.
Final state equals the exactly-once outcome. Poison events go to
the DLQ topic with their errors and source coordinates, their
offsets commit, and later valid events still process.

```bash
.venv/bin/python -m pharmaflow stream-produce --log-dir /tmp/m4/log --events sample_data/stream_events.jsonl
.venv/bin/python -m pharmaflow stream-consume --log-dir /tmp/m4/log --db /tmp/m4/pharma.db --group reconciliation-v1
#   Lag before: 4. Consumed: read=4 applied=4 skipped_dlq=0 duplicates=0. Lag after: 0.
```

### Serving, benchmarks, CI, and Terraform (M5 and M6)

`api/app.py` is a FastAPI app factory wired to `SqliteStore` at
`PHARMAFLOW_DB`. Endpoints are `/health`, `POST /imports`
(multipart CSV upload), `GET /imports`, `/inventory`, `/alerts`,
`/reconciliation`, `/data-quality`, `/metrics`, (from M9)
`/pipeline-runs` and `/pipeline-runs/latest`, and (from M11)
`/stream-consumption` and `/stream-consumption/latest`, and (from M12)
`/dead-letters` and `/dead-letters/latest`, and (from M13)
`POST /dead-letters/{id}/replay`, `/dead-letter-replays`, and
`/dead-letter-replays/latest`, and (from M14)
`/replay-outcomes`, `/replay-outcomes/latest`, and
`GET /dead-letter-replays/{replay_id}` (one replay with its
outcomes embedded). From M15 every replay response also carries
`outcome` — the latest outcome for the replay's own group, or
`"pending"` — and `/dead-letter-replays` accepts `?outcome=` to
filter to one status. From M16 every dead-letter response also
carries `replay_status` (`"replayed"` / `"not_replayed"`) and
`latest_replay_id`, and `/dead-letters` accepts
`?replay_status=` to filter to one status. From M17 every
dead-letter response also carries `replay_outcome`
(`"not_replayed"` / `"pending"` / `"applied"` / `"duplicate"` /
`"dead_lettered"` — the latest replay's latest outcome for its
own group), and `/dead-letters` accepts `?replay_outcome=` to
filter to one outcome. From M18
`GET /dead-letter-summary` returns one row per consumer group
with the count of recorded dead letters in each replay-outcome
bucket (`total` plus `not_replayed` / `pending` / `applied` /
`duplicate` / `dead_lettered`, zeros included), with `?group=`
to restrict to one group, and `/metrics` renders the same counts
as `pharmaflow_dead_letters_by_outcome_total` gauges. From M19
each summary row also carries `oldest_unresolved_at` and
`oldest_unresolved_age_seconds`. From M20
`POST /dead-letters/replay-oldest` re-publishes a group's oldest
dead letter that has no replay for its own group yet, without the
caller knowing its record id (body `{"group": "...",
"corrections": {...}}`; 404 when the group has no unreplayed
letter), and the `dead-letter-replay-oldest` CLI does the same.
From M21 `POST /dead-letters/replay-oldest/preview` and
`dead-letter-replay-oldest --dry-run` preview that replay —
the letter, the original payload, the corrected payload, and
whether it would pass validation — publishing and recording
nothing. From M22 `POST /dead-letters/{id}/replay/preview`
and `dead-letter-replay --dry-run` do the same for an
explicit dead-letter id.
The API was verified
live under uvicorn and by 9 TestClient tests, including a second
app instance on the same database file reading inventory back.
Serving from a threadpool surfaced one real fix: `SqliteStore`
opens with `check_same_thread=False`.

Benchmarks, CI, and Terraform are covered in the status table
above and in STATUS.md. The CI workflow installs the full dev
dependencies, runs pytest, and adds a dbt job. The YAML is valid
and the dbt commands were re-run locally, but the workflow file
exists only in this local checkout. A read-only check of the public
GitHub branch on 2026-10-28 found no `.github/workflows/ci.yml`
and no `.github` directory there, so CI has never run. Terraform
was reviewed for consistency with the running architecture
(Postgres 16, API port 8000, database name and user matching
compose). It remains unapplied and unvalidated.

### Analytics bulk load (M7)

Profiling showed the 61.610s at 50k rows was load time, not SQL:
about 58.9s of row-by-row DuckDB INSERTs, against about 0.07s for
the aggregations. The loader now streams raw rows from SQLite in
`fetchmany` chunks into DuckDB's appender. The analytics SQL and
output structures are unchanged. A correctness gate in
`tests/test_m7.py` asserts the old and new loaders produce
identical full reports on the sample data and on a generated 5,000
row dataset. See the Benchmarks section for the re-measured
figures and their variance.

### Observability (M8)

`pharmaflow/observability.py` renders streaming lag and DLQ counts
as Prometheus gauges, computed from the broker's own offsets and
DLQ topic size at read time, so the gauges cannot drift from the
broker's bookkeeping. It also renders per-task pipeline gauges
from a `PipelineResult`. A skipped task renders success 0, never
green. The `stream-metrics` CLI prints the streaming gauges, and
`GET /metrics` includes them when a broker log directory is
configured through arguments or environment variables. Gauges
appear only when the log directory already exists, so an
unconfigured app returns exactly its previous output and a GET
never creates broker files. Prometheus and Grafana remain compose
declarations. No scraper, dashboard, or alert rule has run. See
[docs/OBSERVABILITY.md](docs/OBSERVABILITY.md).

### Durable pipeline-run history (M9)

Schema version 1 to 2 adds a `pipeline_runs` table. The migration
is additive: a new table plus a version bump, with no existing
table or row altered. A hand-built version 1 database opens as
version 2 with its rows intact. `run_daily` appends every completed
run, success or failure, including re-runs of the same logical
date, and sets `result.run_id`. History is served by `GET
/pipeline-runs` (newest first, limit clamped to 1 to 100), `GET
/pipeline-runs/latest` (404 when no run exists), the
`pipeline-runs` CLI, and logical-date-labelled pipeline gauges on
`/metrics` plus `pharmaflow_pipeline_runs_total`. Runs executed
through the DAG's recorded task wrappers (M25) are recorded
into the same history, one row per logical date marked
`source=task-path`; `run-task-path` drives the same wrappers
locally. No Airflow server run is claimed. The Postgres
store does not persist runs.

### Durable stream-consumption history (M11)

Schema version 2 to 3 adds a `stream_consumption_runs` table; the
migration is additive in the same way (a hand-built version 2
database opens as version 3 with its rows intact). Every *completed*
`stream-consume` run appends its finished `ConsumeResult` — records
read, applied, duplicates, dead-lettered, lag before/after — and
sets `result.record_id`. A run interrupted mid-consume (including
the crash-simulation hook) records nothing. History is served by
`GET /stream-consumption` (newest first, optional `?group=`, limit
clamped to 1 to 100), `GET /stream-consumption/latest` (404 when no
run exists), the `stream-consumption` CLI, and per-group summed
consumption gauges on `/metrics`. The Postgres store does not persist
consumption runs.

### Durable dead-letter history (M12)

Schema version 3 to 4 adds a `dead_letters` table; the migration
is additive in the same way (a hand-built version 3 database opens
as version 4 with its rows intact). Every poison event a *completed*
`stream-consume` run dead-letters is appended — the consumer group,
the event id (empty when the raw record carried none), the
validation errors, and the source topic/partition/offset — and the
row ids are collected on `result.dead_letter_ids`. A run interrupted
mid-consume records nothing; its dead letters live in the broker
DLQ topic only. History is served by `GET /dead-letters` (newest
first, optional `?group=`, limit clamped to 1 to 100), `GET
/dead-letters/latest` (404 when no dead letter exists), the
`dead-letters` CLI, and per-group dead-letter totals
(`pharmaflow_dead_letters_total`) on `/metrics`. A poison event
re-read after a crash is recorded once per completed run that
dead-lettered it. The Postgres store does not persist dead letters.

### Dead-letter replay (M13)

Schema version 4 to 5 adds a `dead_letter_replays` table; the
migration is additive in the same way (a hand-built version 4
database opens as version 5 with its rows intact). A recorded dead
letter can be corrected and re-driven into the consumer:
`dead-letter-replay` (CLI) or `POST /dead-letters/{id}/replay`
(API, 201) reads the original record back from the broker at the
dead letter's source coordinates, applies the caller's field
corrections on top of it (`{"corrections": {...}}`; empty means
re-publish the original unchanged), validates the result through
the same `parse_event` rules the consumer applies, and
re-publishes it to the original topic with the original event id.
The event id cannot be changed by a correction (it is the dedupe
key), except when the original record carried none — then the
corrections must supply one. A payload that still fails validation
is rejected (422 via the API, exit 2 via the CLI) and records
nothing; the dead letter stays replayable. The replay is appended
to `dead_letter_replays` — which dead letter it fixed, the group,
the corrected payload as published, and the broker coordinates of
the re-published record — and served by `GET /dead-letter-replays`
(newest first, optional `?dead_letter_id=` / `?group=`, limit
clamped to 1 to 100), `GET /dead-letter-replays/latest` (404 when
no replay exists), the `dead-letter-replays` CLI, and per-group
replay totals (`pharmaflow_dead_letter_replays_total`) on
`/metrics`. Replaying the same dead letter twice appends two rows;
the consumer's event-id dedupe makes the second copy a no-op when
it is consumed, which is verified by test (applied 1, duplicates
1). The replay never applies an event directly, so whether the
corrected event was applied is decided by the next `stream-consume`
run and shows up in its consumption history; a replayed event that
still fails at apply time is dead-lettered again as a new row.
Since M14 that new dead letter is linked back to the replay that
produced it through the outcome row (see below).
The Postgres store does not persist replays.

### Replay outcome linkage (M14)

Schema version 5 to 6 adds a `dead_letter_replay_outcomes` table;
the migration is additive in the same way (a hand-built version 5
database opens as version 6 with its rows intact). When a completed
`stream-consume` run processes a re-published record, one outcome
row is appended per (replay, group): the outcome — `applied`,
`duplicate` (a second copy of a double replay, or an event another
group already applied first, since the dedupe table is per-store),
or `dead_lettered` — the new dead-letter row id when the replayed
event was dead-lettered again, and the consumption run id that
decided it. The link key is the broker coordinates of the
re-published record (topic/partition/offset), not the event id, so
the record is identified even when the run could not recover its
event id. Only the replay's own group gets an outcome; a run
interrupted mid-consume records nothing, so an event applied
pre-crash and redelivered afterwards is recorded as a duplicate by
the recovery run. One outcome per (replay, group) is enforced by a
UNIQUE constraint, so a replay's outcome is decided once and never
overwritten. A replay with no outcome row has not been consumed yet
(pending). History is served by `GET /replay-outcomes` (newest
first, optional `?replay_id=` / `?group=` / `?outcome=`, limit
clamped to 1 to 100), `GET /replay-outcomes/latest` (404 when no
outcome exists), `GET /dead-letter-replays/{replay_id}` (the replay
with its outcomes embedded; 404 for an unknown id), the
`replay-outcomes` CLI, and per-group, per-outcome totals
(`pharmaflow_dead_letter_replay_outcomes_total`) on `/metrics`. The
Postgres store does not persist outcomes.

### Replay status on the listing (M15)

No schema change. Every replay response now carries `outcome`: the
latest outcome for the replay's own group (`applied` /
`duplicate` / `dead_lettered`), or `"pending"` when no outcome row
exists yet — so `GET /dead-letter-replays` (and the
`dead-letter-replays` CLI) answers the whole queue in one call
instead of requiring a second call to `/replay-outcomes`. The
status is derived at read time from the M14 outcome table, in one
query for the whole listing (`latest_outcomes_for_replays`), and
only the replay's own group decides it. The listing accepts
`?outcome=` / `--outcome` to filter to one status (`pending`
included); an unknown status is a 422 on the API. The single
replay endpoint carries the same scalar alongside its embedded
outcomes list, and the POST replay response reports `"pending"`.

### Replay status on the dead-letter listing (M16)

No schema change (still version 6). Every dead-letter response now
carries `replay_status` (`"replayed"` / `"not_replayed"` for the
letter's own group) and `latest_replay_id` (the newest replay's row
id, or null) — so `GET /dead-letters` (and the `dead-letters` CLI)
answers the whole queue in one call instead of requiring a second
call to `/dead-letter-replays`. The status is derived at read time
from the M13 replay table, in one query for the whole listing
(`latest_replays_for_dead_letters`), and only the letter's own
group decides it. The listing accepts `?replay_status=` /
`--replay-status` to filter to one status; an unknown status is a
422 on the API. The replay's own outcome is answered by the replay
listing (M15), not here.

### Replay outcome on the dead-letter listing (M17)

No schema change (still version 6). Every dead-letter response now
carries `replay_outcome`: `"not_replayed"` when no replay exists
for the letter's own group, `"pending"` when the latest replay has
not been consumed yet, or the latest replay's latest outcome for
its group (`"applied"` / `"duplicate"` / `"dead_lettered"`) — so
`GET /dead-letters` (and the `dead-letters` CLI) says whether the
fix worked without a second call to `/dead-letter-replays` or
`/replay-outcomes`. The outcome is derived at read time from the
M13 replay and M14 outcome tables, in the same two one-query
lookups M15/M16 already use
(`latest_replay_outcomes_for_dead_letters`), and only the letter's
own group decides it. A dead letter replayed twice maps to the
newer replay and its outcome. The listing accepts
`?replay_outcome=` / `--replay-outcome` to filter to one outcome
(`not_replayed` and `pending` included); an unknown value is a
422 on the API. The two filters compose.

### Dead-letter queue summary (M18)

No schema change (still version 6). `GET /dead-letter-summary`
(and the `dead-letter-summary` CLI) returns one row per consumer
group with the count of recorded dead letters in each
replay-outcome bucket — `total` plus `not_replayed` / `pending` /
`applied` / `duplicate` / `dead_lettered`, zeros included — so an
operator can see how many letters are still awaiting a fix per
group without counting the listing rows. The counts are derived at
read time from the M12/M13/M14 tables in a single query
(`dead_letter_queue_summary`), using the same classification the
M17 listing uses, so the summary and the listing can never
disagree. `?group=` / `--group` restricts to one group; an unknown
group returns an empty list. The same counts are rendered on
`/metrics` as `pharmaflow_dead_letters_by_outcome_total` gauges.

### Dead-letter queue aging (M19)

No schema change (still version 6). Each summary row also
carries `oldest_unresolved_at` and
`oldest_unresolved_age_seconds` — the recorded time and age of
the group's oldest letter still awaiting a fix (`not_replayed`
or `pending`), null when the group has none — so an operator can
see how long the oldest unfixed poison event has been waiting.
A `dead_lettered` letter does not count as unresolved: its
replay failed again, and the new dead letter that failure
produced is the unresolved one. The aging is derived at read
time by a second aggregate query over the same classification
the counts use. `/metrics` renders the age as a
`pharmaflow_dead_letter_oldest_unresolved_age_seconds` gauge per
group with an unresolved letter; the CLI prints
`oldest_unresolved=<timestamp> (<age>s ago)` or
`oldest_unresolved=none`.

### Oldest-first replay (M20)

No schema change (still version 6). `dead-letter-replay-oldest`
(CLI) and `POST /dead-letters/replay-oldest` (API 0.15.0) replay
a group's oldest recorded dead letter that has no replay for its
own group yet, without the caller knowing its record id — so an
operator can work the queue in age order instead of looking ids
up from the listing. A letter whose latest replay is still
pending already has a replay in flight and is skipped; a letter
whose replay was dead-lettered again is superseded by the new
dead letter that failure produced, so that new row is the
candidate instead. The selection is one query over the M12/M13
tables (`oldest_unreplayed_dead_letter`), and the replay itself
is the same M13 re-publish — validated through the same
`parse_event` rules, original event id kept — so its outcome is
decided by the next `stream-consume` run. A group with no
unreplayed letter is exit 2 on the CLI and 404 on the API.

### Oldest-first replay preview (M21)

No schema change (still version 6). `dead-letter-replay-oldest
--dry-run` (CLI, `--json` for structured output) and
`POST /dead-letters/replay-oldest/preview` (API 0.16.0) are
the dry run for M20: same letter selection, same original
record read back, same corrections, same validation — then
nothing is published and nothing is recorded, so the letter
stays the replay-oldest candidate. The preview and the real
replay share one preparation path, so a valid preview's
corrected payload is exactly what the replay publishes. A
still-invalid fix returns a preview with `valid` false and
the validation errors (CLI exit 0, API 200) instead of
failing, so the attempted fix can be inspected before it
goes on the broker. A valid preview validates the payload
only; the apply-time outcome is still decided by the next
`stream-consume` run.

### Replay preview by record id (M22)

No schema change (still version 6). `dead-letter-replay
--dry-run` (CLI, `--json` for structured output) and
`POST /dead-letters/{id}/replay/preview` (API 0.17.0) extend
the M21 dry run to an explicit dead-letter id, so any
recorded letter can be checked before replay, not only the
group's oldest. Same original record read back, same
corrections, same validation through the shared preparation
path; nothing is published and nothing is recorded, and a
still-invalid fix returns a preview with `valid` false
instead of failing. Unlike the M21 preview there is no
candidate selection: a letter that already has a replay can
still be previewed by id. An unknown id is exit 2 on the
CLI and 404 on the API.

### Batch replay of payload-valid letters (M23)

No schema change (still version 6). `dead-letter-replay-batch`
(CLI, `--json` for structured output) and `POST
/dead-letters/replay-batch` (API 0.18.0) sweep a group's
unreplayed dead letters oldest first, up to a limit on how
many are examined (default 20, max 100), and re-publish each
whose payload already passes validation with no corrections:
the state failures a fix has since resolved. Letters needing
corrections are skipped and reported with their validation
errors, not replayed, and a letter that cannot be read back
from the broker is skipped with that error, so one bad letter
never aborts the batch. Each replayed letter goes through the
same publish and recording path as a single replay. An empty
queue is an empty report, not an error.

### Batch replay preview (M24)

No schema change (still version 6). `dead-letter-replay-batch
--dry-run` (CLI, `--json` for structured output) and `POST
/dead-letters/replay-batch/preview` (API 0.19.0) are the dry
run for M23: same letter selection, same oldest-first order,
same limit, same validation through a shared examination
path, then nothing is published and nothing is recorded. A
payload-valid letter is reported as `would_replay` with the
exact payload a real batch would publish; a letter needing
corrections, or one that cannot be read back from the
broker, is reported as `would_skip` with the same errors the
real batch would carry. Every examined letter stays a batch
candidate, so a following real batch replays the previewed
payloads. An empty queue is an empty preview, not an error.

### Transform re-run idempotence (M26)

No schema change (still version 6), no API change (still
0.20.0). Re-running a completed pipeline over the same
warehouse file now succeeds in both `run_daily` and the
task path: the transform drops each existing warehouse
object by its catalogued kind before rebuilding, instead
of issuing a fixed `DROP TABLE` that DuckDB rejects when
the object is a view. A backfill re-run of a completed
date completes with identical model counts, and bad data
still fails the schema tests on the re-run.

### Pipeline-run retention (M27)

No schema change (still version 6), API 0.21.0. The
`pipeline_runs` table grows without bound, so retention
is now a per-source count: `pipeline-runs-prune` (CLI)
and `POST /pipeline-runs/prune` (API) keep the newest
`keep_per_source` runs of each source (`run-daily` and
`task-path`, default 10, max 100) and delete the rest,
returning a report with per-source kept/pruned counts
and pruned ids. The latest run of every source is kept
by construction, so the prune can never remove the run
`/pipeline-runs/latest` serves or the gauges on
`/metrics` are labelled with; `pharmaflow_pipeline_runs_total`
drops to the kept count. A `--dry-run` flag (and
`"dry_run": true` in the API body) reports what would
be pruned without deleting anything. A `keep_per_source`
that is not a positive integer is a 422 on the API and
an exit-2 error on the CLI.

## Layout

```text
pharmaflow/     core: ingestion, validation, quarantine, reconciliation, alerts, audit, metrics (stdlib only)
                plus the store protocol, SQLite store (M2), Postgres store (M2, code only, not run),
                data-quality report (M2), analytics.py (DuckDB, M3), transform.py (dbt model SQL, M3),
                orchestration.py (task callables plus local runner, M3), streaming.py (M4: FileLogBroker
                tested, Kafka adapter not run, idempotent consumer, DLQ), observability.py (M8: lag, DLQ,
                and pipeline gauges in Prometheus text; M11: stream-consumption gauges; M12: dead-letter gauges; M13: dead-letter replay totals; M14: replay-outcome gauges; M18: dead-letter queue-summary gauges; M19: oldest-unresolved age gauge)
api/            FastAPI serving layer (M5: SQLite-backed via PHARMAFLOW_DB, verified live and by tests;
                pipeline-runs endpoints added in M9; stream-consumption endpoints added in M11;
                dead-letters endpoints added in M12; dead-letter replay endpoints added in M13;
                replay-outcome endpoints added in M14; replay status on the listing in M15;
                replay status on the dead-letter listing in M16; replay outcome on the dead-letter listing in M17; dead-letter queue summary in M18; queue aging in M19; oldest-first replay in M20; oldest-first replay preview in M21; replay preview by record id in M22; batch replay in M23; batch replay preview in M24; pipeline-run retention in M27)
benchmarks/     run_benchmarks.py and RESULTS.md with documented conditions (M6, M7, reproduction run)
sample_data/    synthetic CSVs, including deliberately bad and duplicate rows; stream_events.jsonl (M4)
tests/          pytest suite, 269 tests through M27
db/             SQL migrations: 001 initial schema, Postgres dialect (M2, not run locally)
dbt/            transformation project, executed in M3 (seed, run, and test green on DuckDB)
airflow/        daily DAG: wiring only; task logic in pharmaflow/orchestration.py (M3, DAG not run)
infra/terraform infra skeleton, reviewed but unapplied and unvalidated (M5/M6)
docs/           failure modes, data quality, observability, streaming design and runbook, Postgres path
```

See [ARCHITECTURE.md](ARCHITECTURE.md) for how the layers fit
together and [STATUS.md](STATUS.md) for what is verified, what is
not run, and what comes next.

## Why the core is stdlib-only

The ingestion core uses only `csv`, `hashlib`, and dataclasses.
That is a deliberate trade-off. The logic that decides whether a
record is kept, quarantined, or skipped as a duplicate should be
testable anywhere, with no database, no Docker, and no cloud
account. FastAPI, DuckDB, dbt, and Airflow sit around that core.
They do not hold it hostage.
