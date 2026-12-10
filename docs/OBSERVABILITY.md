# PharmaFlow observability (M8, M9, M10, M11, M12, M13, M14, M15, M16, M17, M18, M19, M20, M21, M22)

## What is exposed, and where it comes from

| Metric | Meaning | Source of truth |
|---|---|---|
| `pharmaflow_rows_in_total` etc. | Ingestion counters (M1/M2, durable since M10) | Derived at read time from recorded imports + audit trail (`durable_metrics`); survives restarts |
| `pharmaflow_stream_lag_records{group,topic}` | Unconsumed records for a consumer group | Broker: partition end offsets minus committed offsets |
| `pharmaflow_stream_partition_lag_records{group,topic,partition}` | Same, per partition (find a stuck partition) | Broker, same calculation |
| `pharmaflow_stream_dlq_records{topic}` | Records dead-lettered to the DLQ topic | DLQ topic size in the broker |
| `pharmaflow_pipeline_succeeded{logical_date}` | 1/0 for the last *stored* daily run | `pipeline_runs` table (M9); label identifies the run |
| `pharmaflow_pipeline_task_success{task,logical_date}` / `pharmaflow_pipeline_task_attempts{task,logical_date}` | Per-task outcome / attempts of the last stored run | Same `pipeline_runs` row |
| `pharmaflow_pipeline_runs_total` | Runs recorded in the store | `COUNT(*)` on `pipeline_runs` |
| `pharmaflow_stream_consumption_runs_total{group}` | Completed consume runs recorded for a group | `stream_consumption_runs` table (M11) |
| `pharmaflow_stream_consumed_read_total{group}` / `pharmaflow_stream_consumed_applied_total{group}` / `pharmaflow_stream_consumed_duplicates_total{group}` / `pharmaflow_stream_consumed_dlq_total{group}` | Sums over completed, recorded consume runs for a group | Same table (M11); sums, not live broker state |
| `pharmaflow_dead_letters_total{group}` | Poison events dead-lettered by completed consume runs for a group | `dead_letters` table (M12); count per group, not live broker state |
| `pharmaflow_dead_letter_replays_total{group}` | Corrected re-publishes of recorded dead letters for a group | `dead_letter_replays` table (M13); count per group — a re-publish, not a claim the event was applied |
| `pharmaflow_dead_letter_replay_outcomes_total{group,outcome}` | What the next completed consume run did with each replayed event, per group and outcome (`applied` / `duplicate` / `dead_lettered`) | `dead_letter_replay_outcomes` table (M14); a replay with no outcome row (not consumed yet) contributes to no count |
| `pharmaflow_dead_letters_by_outcome_total{group,outcome}` | Recorded dead letters per group, by each letter's replay outcome (`not_replayed` / `pending` / `applied` / `duplicate` / `dead_lettered`) | `dead_letters` + `dead_letter_replays` + `dead_letter_replay_outcomes` tables (M18); derived at read time in one query, zeros included |
| `pharmaflow_dead_letter_oldest_unresolved_age_seconds{group}` | Age in seconds of the group's oldest recorded dead letter still awaiting a fix (`not_replayed` / `pending`); absent when the group has no unresolved letter | Same tables as the summary counts (M19); derived at read time by a second aggregate query over the same classification |
| `pharmaflow_pipeline_succeeded` (unlabeled) | 1/0 for an in-memory `PipelineResult` | `render_pipeline_prometheus` without a label (M8 form, unchanged) |

The streaming numbers are deliberately **not** a second counter: they
are computed from the broker's own offsets at scrape time, so they
cannot drift from what the consumer will actually do next. A lag that
grows while the DLQ count stays flat means the consumer is behind; a
DLQ count that grows means upstream data is bad (see
`docs/STREAMING_DESIGN.md` for the poison-event policy).

## Pipeline runs are stored (M9)

Every completed `run-daily` execution is appended to the
`pipeline_runs` table in the operational SQLite database (schema
version 2. Opening a version-1 database migrates additively: a new
table only, existing rows untouched, version bumped to 2). Successes,
failures, and re-runs of the same logical date are all recorded; the
latest run is the highest row id. History is queryable without
re-running anything:

```bash
python -m pharmaflow pipeline-runs --db pharmaflow.db            # newest first
python -m pharmaflow pipeline-runs --db pharmaflow.db --latest --json
curl localhost:8000/pipeline-runs/latest
curl localhost:8000/metrics   # last stored run's gauges, logical_date-labelled
```

`GET /pipeline-runs/latest` returns 404 when no run has been recorded
yet, and `/metrics` serves no pipeline gauges in that case. That
matches the behaviour before M9. The Postgres store does not persist runs
(code-only path, unverified); the Airflow DAG wires the individual
task callables, not `run_daily`, so runs executed under Airflow are
not recorded by this mechanism. Only local `run-daily` executions
are. That is a stated limit, not an oversight to paper over.

## Pipeline-run retention (M27)

The `pipeline_runs` table grows without bound — every completed run
appends, including same-date re-runs and both recording paths
(`run-daily` and the M25 task path). Retention is a per-source
count: `prune_pipeline_runs` keeps the newest `keep_per_source`
rows of each source and deletes the rest. The latest run of every
source is kept by construction (`keep_per_source` below 1 is an
error, above 100 clamps to 100), so a prune can never remove the
run `/pipeline-runs/latest` serves or the gauges on `/metrics`
are labelled with; `pharmaflow_pipeline_runs_total` drops to the
kept count. A pruned task-path row for an old logical date means a
later re-run of that date starts a fresh row instead of reusing
the pruned one. No schema change, still version 6.

```bash
python -m pharmaflow pipeline-runs-prune --db pharmaflow.db --keep-per-source 10
python -m pharmaflow pipeline-runs-prune --db pharmaflow.db --keep-per-source 10 --dry-run
curl -X POST localhost:8000/pipeline-runs/prune -d '{"keep_per_source": 10}'
```

`--dry-run` (and `"dry_run": true`) reports what would be pruned
without deleting anything. A `keep_per_source` that is not a
positive integer is a 422 on the API and an exit-2 error on the CLI.

## Using it

```bash
# CLI: lag for two groups + DLQ size, as Prometheus text
python -m pharmaflow stream-metrics --log-dir /var/pharmaflow/broker \
  --group reconciliation-v1 --group alerts-v1

# API: /metrics gains the streaming gauges when a broker is configured
PHARMAFLOW_STREAM_LOG_DIR=/var/pharmaflow/broker \
PHARMAFLOW_STREAM_GROUPS=reconciliation-v1,alerts-v1 \
  uvicorn api.app:app --port 8000
curl localhost:8000/metrics
```

Without that configuration, `/metrics` returns exactly the M5
ingestion counters. No empty streaming gauges appear, and a GET never
creates broker files (gauges appear only when the log directory
already exists).

## Ingestion counters are durable (M10)

The four row counters plus `imports_total` are the data-quality
report totals, computed from the recorded imports at read time, so
`/metrics` and `python -m pharmaflow ingest` print the same numbers
a fresh process would. Each distinct file is counted once, at its
first import; a duplicate-file re-import adds to
`files_already_imported` only (counted from the audit trail), never to
`rows_in` again. The in-memory session counter still counts every
ingest call, including re-imports — the two views differ by design,
and the difference is the honest statement of what a re-import did.
No new table or migration was needed: the imports table (M2) and the
audit table already held everything. Verified by
`tests/test_m10.py`: cross-restart SQLite reopen, a second FastAPI
app instance on the same DB file, and two separate CLI processes.

## Stream consumption history is stored (M11)

Every *completed* `stream-consume` execution is appended to the
`stream_consumption_runs` table in the operational SQLite database
(schema version 3. Opening a version-2 database migrates additively:
a new table only, existing rows untouched, version bumped to 3).
The recorded row is the finished `ConsumeResult`: group, topic,
records read, applied, duplicates (redelivered events recognised by
event id), poison events dead-lettered, and lag before/after. A
no-op catch-up (read 0) is still recorded — it proves the group was
checked and was current — and a re-run after a crash records the
duplicates column showing the redelivery. History is queryable
without re-running anything:

```bash
python -m pharmaflow stream-consumption --db pharmaflow.db            # newest first
python -m pharmaflow stream-consumption --db pharmaflow.db --group reconciliation-v1 --latest --json
curl localhost:8000/stream-consumption/latest
curl localhost:8000/metrics   # per-group summed consumption gauges
```

`GET /stream-consumption/latest` returns 404 when no consume run has
been recorded yet, and `/metrics` serves no stream-consumption gauges
in that case. The gauges are sums over recorded, completed runs —
they answer "what has this group consumed so far?", while the M8
broker gauges answer "what is waiting right now?". A run interrupted
mid-consume (including the crash-simulation hook) is never recorded:
its partial application shows up in inventory and in the dedupe
table, not in this history. The Postgres store does not persist
consumption runs (code-only path, unverified).

## Dead letters are stored (M12)

Every poison event a *completed* `stream-consume` run dead-letters
is appended to the `dead_letters` table in the operational SQLite
database (schema version 4. Opening a version-3 database migrates
additively: a new table only, existing rows untouched, version
bumped to 4). The recorded row is the finished `DeadLetter`: the
consumer group that dead-lettered it, the event id (empty when the
raw record carried none), the validation errors, and the source
topic/partition/offset where the poison record sits in the broker
log. History is queryable without reading the broker log:

```bash
python -m pharmaflow dead-letters --db pharmaflow.db            # newest first
python -m pharmaflow dead-letters --db pharmaflow.db --group reconciliation-v1 --latest --json
curl localhost:8000/dead-letters/latest
curl localhost:8000/metrics   # per-group dead-letter totals
```

`GET /dead-letters/latest` returns 404 when no dead letter has been
recorded yet, and `/metrics` serves no dead-letter gauge in that
case. The gauge is a count per group over completed, recorded runs —
it answers "which poison events have we seen, and how many per
group?", while the M8 `pharmaflow_stream_dlq_records` gauge answers
"how many records are waiting in the DLQ topic right now?". A run
interrupted mid-consume is never recorded: its dead letters live in
the broker DLQ topic only. A poison event re-read after a crash is
recorded once per completed run that dead-lettered it (the same
per-run semantics as the consumption history's duplicates column),
so one event id can legitimately appear more than once, under
different groups or different runs. The Postgres store does not
persist dead letters (code-only path, unverified).

## Dead letters can be replayed (M13)

A recorded dead letter can be corrected and re-driven into the
consumer instead of sitting in the DLQ forever:

```bash
python -m pharmaflow dead-letter-replay --db pharmaflow.db --log-dir /var/pharmaflow/broker \
  --id 1 --corrections '{"quantity_sold": 5}'
python -m pharmaflow dead-letter-replays --db pharmaflow.db --json
curl -X POST localhost:8000/dead-letters/1/replay \
  -H 'Content-Type: application/json' -d '{"corrections": {"quantity_sold": 5}}'
curl localhost:8000/dead-letter-replays/latest
curl localhost:8000/metrics   # per-group replay totals
```

The replay reads the original record back from the broker at the
dead letter's source coordinates, applies the caller's field
corrections on top of it, validates the result through the same
`parse_event` rules the consumer applies, and re-publishes it to
the original topic **with the original event id**. Omitting
`--corrections` re-publishes the original payload unchanged, which
is the right fix when the poison was a state failure at apply time
(a sale for a SKU that did not exist yet) rather than a malformed
payload. A payload that still fails validation is rejected and
records nothing; the dead letter stays replayable. The event id
cannot be changed by a correction (it is the dedupe key), except
when the original record carried none — then the corrections must
supply one.

The replay is appended to the `dead_letter_replays` table (schema
version 5. Opening a version-4 database migrates additively: a new
table only, existing rows untouched, version bumped to 5): which
dead letter it fixed, the group, the corrected payload as
published, and the broker coordinates of the re-published record.
Replaying the same dead letter twice appends two rows; the
consumer's event-id dedupe is what makes the second copy a no-op
when it is consumed, not any uniqueness rule in the replay table.

The replay gauge counts re-publishes, not applications: whether
the corrected event was *applied* is decided by the next
`stream-consume` run and shows up in its consumption history
(M11). `POST /dead-letters/{id}/replay` returns 404 for an unknown
dead-letter id, 422 when the corrected payload still fails
validation, 400 when the replay cannot proceed (a correction
changing the event id, or the original record missing from the
broker log), and 503 when no broker log directory is configured
(`PHARMAFLOW_STREAM_LOG_DIR`). `GET /dead-letter-replays/latest`
returns 404 when no replay has been recorded yet, and `/metrics`
serves no replay gauge in that case. The Postgres store does not
persist replays (code-only path, unverified).

## Replay outcomes close the loop (M14)

The M13 gauge says a replay was re-published; it does not say what
happened next. M14 records exactly that, per replay, when the
replay's group's next *completed* `stream-consume` run processes
the re-published record:

```bash
python -m pharmaflow replay-outcomes --db pharmaflow.db --json
python -m pharmaflow replay-outcomes --db pharmaflow.db --replay-id 1 --latest
curl localhost:8000/replay-outcomes/latest
curl localhost:8000/dead-letter-replays/1   # the replay, with its outcomes embedded
curl localhost:8000/metrics   # per-group, per-outcome totals
```

One outcome row is appended to the `dead_letter_replay_outcomes`
table (schema version 6. Opening a version-5 database migrates
additively: a new table only, existing rows untouched, version
bumped to 6) per (replay, group): the outcome — `applied`,
`duplicate`, or `dead_lettered` — the new dead-letter row id when
the replayed event was dead-lettered again, and the consumption
run id that decided it. A replay with no outcome row has not been
consumed yet: it is pending, not failed, and contributes to no
outcome count. `GET /dead-letter-replays/{id}` returns 404 for an
unknown replay id, and `GET /replay-outcomes/latest` returns 404
when no outcome has been recorded yet; `/metrics` serves no outcome
gauge in that case.

The link key is the broker coordinates of the re-published record
(topic/partition/offset), not the event id: coordinates identify
the record even when the run could not recover its event id. Only
the replay's own group gets an outcome — another group consuming
the same topic sees the replayed event as its own business
(usually a duplicate, since the dedupe table is per-store, see
M11), not as the replay's fate. A run interrupted mid-consume
(including the crash-simulation hook) records nothing, so an event
applied pre-crash and redelivered afterwards is seen as a
duplicate by the recovery run — and that is what is recorded,
because the outcome describes what the completed run did. One
outcome per (replay, group) is enforced by a UNIQUE constraint: a
replay's outcome is decided once and never overwritten. The
Postgres store does not persist outcomes (code-only path,
unverified).

## Replay status on the listing (M15)

M14 recorded the outcome, but the replay listing did not show it:
an operator listing replays had to call `/replay-outcomes` (or one
single-replay call per replay) to learn which were pending, applied,
duplicated, or dead-lettered again. M15 attaches the status to
every replay response — the listing, the latest endpoint, the
single-replay endpoint, and the POST replay response (always
`"pending"` there, since the replay has just been published):

```bash
python -m pharmaflow dead-letter-replays --db pharmaflow.db --json
python -m pharmaflow dead-letter-replays --db pharmaflow.db --outcome pending
curl localhost:8000/dead-letter-replays?outcome=applied
```

Each row carries `outcome`: the latest outcome for the replay's own
group (`applied` / `duplicate` / `dead_lettered`), or `"pending"`
when no outcome row exists yet. No schema change — the status is
derived at read time from the M14 outcome table, in one query for
the whole listing (`latest_outcomes_for_replays`), so a listing of
up to 100 replays costs one extra query, not one per row. An
outcome recorded for a different group never leaks into a replay's
status: only the replay's own group decides it. `?outcome=` /
`--outcome` filters to one status (`pending` included); an unknown
status is a 422 on the API and rejected by the CLI.

## Replay status on the dead-letter listing (M16)

M13 made replays queryable, but the dead-letter listing did not say
whether a letter had been replayed: an operator listing dead
letters had to call `/dead-letter-replays` (or one call per dead
letter) to learn which were still awaiting a fix. M16 attaches the
status to every dead-letter response — the listing, the latest
endpoint — so one call answers the queue:

```bash
python -m pharmaflow dead-letters --db pharmaflow.db --json
python -m pharmaflow dead-letters --db pharmaflow.db --replay-status not_replayed
curl localhost:8000/dead-letters?replay_status=replayed
```

Each row carries `replay_status` (`"replayed"` / `"not_replayed"`
for the letter's own group) and `latest_replay_id` (the newest
replay's row id, or null). No schema change — the status is derived
at read time from the M13 replay table, in one query for the whole
listing (`latest_replays_for_dead_letters`), so a listing of up to
100 dead letters costs one extra query, not one per row. A replay
recorded for a different group never leaks into a dead letter's
status: only the letter's own group decides it (the same scoping
rule as M15, and a replay's default group is the dead letter's
group, M13). A dead letter replayed twice maps to the newer replay.
`?replay_status=` / `--replay-status` filters to one status; an
unknown status is a 422 on the API and rejected by the CLI. The
replay's own outcome (applied / duplicate / dead-lettered again)
is a separate question, answered by the replay listing (M15).

## Replay outcome on the dead-letter listing (M17)

M16 said whether a dead letter had been replayed, but not whether
the replay worked: a letter whose replay was applied and one whose
replay was dead-lettered again both read `"replayed"`. M17 attaches
the outcome to every dead-letter response — the listing and the
latest endpoint — so one call tells the operator whether the fix
worked:

```bash
python -m pharmaflow dead-letters --db pharmaflow.db --json
python -m pharmaflow dead-letters --db pharmaflow.db --replay-outcome applied
curl localhost:8000/dead-letters?replay_outcome=dead_lettered
```

Each row carries `replay_outcome`: `"not_replayed"` when no replay
exists for the letter's own group, `"pending"` when the latest
replay has not been consumed yet, or the latest replay's latest
outcome for its group (`"applied"` / `"duplicate"` /
`"dead_lettered"`). No schema change — the outcome is derived at
read time from the M13 replay and M14 outcome tables, in the same
two one-query lookups M15/M16 already use
(`latest_replay_outcomes_for_dead_letters`), so a listing of up to
100 dead letters costs two extra queries, not one per row. A dead
letter replayed twice maps to the newer replay and its outcome; an
outcome recorded for a different group never leaks into a dead
letter's status. `?replay_outcome=` / `--replay-outcome` filters
to one outcome; an unknown value is a 422 on the API and rejected
by the CLI. The two filters compose (`?replay_status=replayed`
with `?replay_outcome=pending` finds replays still awaiting a
consume run). The outcome is only as fresh as the last completed
consume run: a replay consumed by a run still in progress (or
crashed mid-run, M14) stays `"pending"` until a completed run
decides it.

## Dead-letter queue summary (M18)

The listing answers the queue per letter, but an operator wanting
"how many letters are still awaiting a fix, per group" had to
count the listing rows themselves. M18 adds the aggregate view:

```bash
python -m pharmaflow dead-letter-summary --db pharmaflow.db
python -m pharmaflow dead-letter-summary --db pharmaflow.db --group reconciliation-v1 --json
curl localhost:8000/dead-letter-summary
```

One row per consumer group that has recorded dead letters:
`total` plus the count in each replay-outcome bucket
(`not_replayed` / `pending` / `applied` / `duplicate` /
`dead_lettered`). No schema change — the counts are derived at
read time from the M12/M13/M14 tables in a single query
(`SqliteStore.dead_letter_queue_summary`), using the same
classification the M17 listing uses, so the summary and the
listing can never disagree. Zeros are included in every row, so a
group with nothing pending reads as zeros, not as a missing row.
`?group=` / `--group` restricts to one group; an unknown group
(or an empty store) returns an empty list. The same counts are
also served on `/metrics` as
`pharmaflow_dead_letters_by_outcome_total{group,outcome}` gauges,
zeros included; no recorded dead letters means no gauge.

## Dead-letter queue aging (M19)

The summary counts say how many letters are still awaiting a
fix, but not how long the oldest one has been waiting — a queue
with one stale letter looks the same as a queue with one fresh
one. M19 adds queue aging to the same rows:

```bash
python -m pharmaflow dead-letter-summary --db pharmaflow.db
# group=reconciliation-v1 total=2 not_replayed=1 pending=0 applied=1 duplicate=0 dead_lettered=0 oldest_unresolved=2026-11-21T03:54:56.295649+00:00 (12s ago)
```

Each row also carries `oldest_unresolved_at` (the `recorded_at`
of the group's oldest recorded dead letter still awaiting a
fix) and `oldest_unresolved_age_seconds` (whole seconds from
that timestamp to now). "Unresolved" means `not_replayed` or
`pending`. A `dead_lettered` letter does not count: its replay
failed again, and the new dead letter that failure produced is
the unresolved one. A group with no unresolved letter carries
both fields as null (CLI: `oldest_unresolved=none`) and serves
no age gauge. No schema change — the aging is derived at read
time from the same tables by a second aggregate query over the
same classification the counts and the M17 listing use, so the
three views can never disagree. The same age is also served on
`/metrics` as a
`pharmaflow_dead_letter_oldest_unresolved_age_seconds{group}`
gauge, one per group with an unresolved letter. The age is only
as fresh as the recorded history: a dead letter from a
crash-interrupted run lives in the broker DLQ topic only and is
not aged, and a replay consumed by a run still in progress stays
`pending` until a completed run decides it.

## Oldest-first replay (M20)

The summary's oldest-unresolved age tells an operator *which*
letter has waited longest, but replaying it still meant looking
up its record id from the listing first. M20 adds the age-order
shortcut, on the CLI and the API:

```bash
python -m pharmaflow dead-letter-replay-oldest --db pharmaflow.db \
  --log-dir broker-log --group reconciliation-v1 \
  --corrections '{"quantity_sold": 5}'
# Replayed oldest unreplayed dead letter #1 (event_id=evt-poison-1) as replay #1
#   published to pharmaflow.inventory.events.v1 partition=2 offset=6 group=reconciliation-v1
#   outcome is decided by the next stream-consume run (applied / duplicate / dead-lettered again)
```

`POST /dead-letters/replay-oldest` takes the same call as JSON
(`{"group": "...", "corrections": {...}}`; the group is
required) and returns the recorded replay (201, `outcome`
always `"pending"`). The letter chosen is the group's oldest
recorded dead letter with no replay for its own group yet — the
same `not_replayed` classification the M17 listing uses, so the
choice always agrees with the listing. A letter whose latest
replay is still pending already has a replay in flight and is
skipped (replaying it again would only publish a duplicate the
consumer dedupes by event id); a letter whose replay was
dead-lettered again is superseded by the new dead letter that
failure produced, so that new row is the candidate instead. A
replay recorded for a different group never counts for this
group. This is deliberately narrower than M19's "unresolved"
(`not_replayed` or `pending`): the age gauge answers how long
the oldest unfixed poison event has waited, while replay-oldest
answers which letter still needs a replay action. No schema
change — the selection is one query over the M12/M13 tables,
and the replay itself is the same M13 re-publish (validated
through the same `parse_event` rules, original event id kept),
so its outcome is decided by the next `stream-consume` run and
shows up in the M14 outcome history and the M15/M17 listings.
When the group has no unreplayed letter the CLI exits 2 and the
API returns 404; a still-invalid correction is a 422 on both,
and a missing group is a 422 on the API.

## Oldest-first replay preview (M21)

M20's replay publishes first and explains after. M21 adds the
dry run: `dead-letter-replay-oldest --dry-run` (CLI) and
`POST /dead-letters/replay-oldest/preview` (API) select the
same letter, read the same original record, apply the same
corrections, and run the same validation — then stop, with
nothing published to the broker and nothing recorded in the
store, so the letter stays the replay-oldest candidate.

```bash
python -m pharmaflow dead-letter-replay-oldest --db pharmaflow.db \
  --log-dir broker-log --group reconciliation-v1 \
  --corrections '{"quantity_sold": 5}' --dry-run
# Preview (dry run): oldest unreplayed dead letter #1 (event_id=evt-poison-1) for group reconciliation-v1
#   source: pharmaflow.inventory.events.v1 partition=2 offset=1 recorded_at=...
#   dead-lettered because: quantity_sold must be >= 1, got -2
#   original event: {"event_id": "evt-poison-1", ..., "quantity_sold": -2, ...}
#   corrected event: {"event_type": "SaleRecorded", ..., "quantity_sold": 5, ...}
#   validation: valid — a real replay would publish the corrected event above
#   dry run: nothing published, nothing recorded; the letter stays the replay-oldest candidate
```

The preview and the real replay share one preparation path
(`_prepare_replay`), so a valid preview's corrected payload is
exactly what the replay publishes. A still-invalid fix is
reported in the preview (`valid` false, `validation_errors`
naming the problems, the attempted overlay shown) rather than
raised: the CLI exits 0 and the API returns 200, because the
preview itself succeeded. `--dry-run --json` prints the
preview as JSON. The structural failures keep the M20
meanings: no unreplayed letter is exit 2 / 404, a missing
group or non-object corrections is 422 on the API, and an
original record missing from the broker log is exit 2 / 400.
A valid preview is a statement about the payload only —
whether the replayed event then applies, duplicates, or
dead-letters again at consume time is still decided by the
next `stream-consume` run.

## Replay preview by record id (M22)

The M21 dry run only covers the oldest-first replay. M22
extends the same preview to an explicit dead-letter id:
`dead-letter-replay --dry-run` (CLI) and
`POST /dead-letters/{id}/replay/preview` (API) read the same
original record, apply the same corrections, and run the
same validation through the shared `_prepare_replay` path —
then stop, with nothing published and nothing recorded, so
the letter stays replayable. There is no candidate
selection: any recorded letter can be previewed, including
one that already has a replay. The preview reports the
group a real replay would record under (the letter's own
group unless overridden).

```bash
python -m pharmaflow dead-letter-replay --db pharmaflow.db \
  --log-dir broker-log --id 2 \
  --corrections '{"quantity_sold": 4}' --dry-run
# Preview (dry run): dead letter #2 (event_id=evt-poison-2) for group reconciliation-v1
#   source: pharmaflow.inventory.events.v1 partition=2 offset=2 recorded_at=...
#   dead-lettered because: quantity_sold must be >= 1, got -3
#   original event: {"event_id": "evt-poison-2", ..., "quantity_sold": -3, ...}
#   corrected event: {"event_type": "SaleRecorded", ..., "quantity_sold": 4, ...}
#   validation: valid — a real replay would publish the corrected event above
#   dry run: nothing published, nothing recorded; the letter stays replayable
```

The failure meanings mirror the M13 replay: an unknown id
is exit 2 / 404, non-object corrections are 422 on the API,
an original record missing from the broker log is exit 2 /
400, and a still-invalid fix is a successful preview with
`valid` false (exit 0 / 200), as in M21.

## Honest limits

- Stream-consumption gauges sum over recorded, completed runs only;
  a crash-interrupted run contributes nothing, and consumption under
  the real Kafka/Redpanda adapter (unverified, no broker here) is not
  recorded by this mechanism.
- Dead-letter history records completed runs only; a poison event
  dead-lettered by a crash-interrupted run is in the broker DLQ topic
  only, and a re-read poison event is recorded once per completed run
  that dead-lettered it. The Postgres store does not persist dead
  letters.
- Dead-letter replays re-publish through the broker; they never
  apply an event directly, so a replayed event that still fails at
  apply time is dead-lettered again by the next consume run as a
  *new* dead-letter row. The replay gauge counts re-publishes, not
  applications. Since M14 that new dead letter is linked back to
  the replay that produced it through the outcome row
  (`new_dead_letter_id`), so the chain dead letter -> replay ->
  outcome -> new dead letter is traversable from one record.
- Ingestion counters are durable from M10 onward (see above); the
  per-process session counters still exist in-memory and are what the
  foundation tests assert. The durable view is the one `/metrics`
  and the CLI print serve.
- Pipeline gauges on `/metrics` describe the last *stored* run; runs
  executed under Airflow (task callables, not `run_daily`) are not
  recorded, and the Postgres store does not persist runs.
- Prometheus/Grafana remain compose declarations only (no Docker in
  this environment): the exposition format above is what a scraper
  would read, but no scraper or dashboard has been run against it.
