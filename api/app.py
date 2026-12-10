"""FastAPI serving layer — M5: verified against the durable SQLite store.

Run:  PHARMAFLOW_DB=pharmaflow.db uvicorn api.app:app --host 0.0.0.0 --port 8000

The app serves *real persisted state*: it is wired to ``SqliteStore``
(the M2 verified store) at the path from the ``PHARMAFLOW_DB``
environment variable (default ``pharmaflow.db`` in the working
directory). State therefore survives a process restart — verified by
``tests/test_api.py``, which creates a second app instance on the same
DB file and reads the inventory back.

``create_app(db_path)`` is the factory tests use to bind an app to a
temporary DB; the module-level ``app`` is what uvicorn serves.

If fastapi is not installed, importing this module raises a clear
ImportError; the ingestion core does not depend on it.
"""
from __future__ import annotations

import os
from datetime import date
from pathlib import Path

try:
    from fastapi import FastAPI, File, Query, UploadFile
    from fastapi.responses import PlainTextResponse
except ImportError as e:  # pragma: no cover
    raise ImportError(
        "FastAPI not installed — install requirements.txt to run the API. "
        "Core ingestion works without it."
    ) from e

from pharmaflow import SqliteStore, build_report, generate_alerts, ingest_bytes
from pharmaflow.metrics import durable_metrics
from pharmaflow.reconciliation import reconcile


def create_app(db_path: str | Path | None = None,
               stream_log_dir: str | Path | None = None,
               stream_groups: list[str] | None = None) -> FastAPI:
    """Build a FastAPI app bound to a SQLite store at ``db_path``.

    Defaults to the ``PHARMAFLOW_DB`` env var, then ``pharmaflow.db``.

    M8 streaming gauges: ``/metrics`` also reports stream lag + DLQ
    size when a broker log dir is configured — via the arguments, or
    via ``PHARMAFLOW_STREAM_LOG_DIR`` + ``PHARMAFLOW_STREAM_GROUPS``
    (comma-separated). Gauges appear only when that directory exists,
    so a plain ``GET /metrics`` never creates broker files, and an
    unconfigured app keeps exactly its previous output.

    M9 pipeline runs: ``GET /pipeline-runs`` (newest first) and
    ``GET /pipeline-runs/latest`` serve the durable run history
    recorded by ``run_daily``; ``/metrics`` additionally renders the
    last stored run's pipeline gauges, labelled with its logical
    date. An app whose database has no recorded runs serves no
    pipeline gauges.

    M10 durable counters: ``/metrics`` renders ingestion counters
    derived from the store's persisted imports + audit trail
    (``durable_metrics``), so a fresh process on the same database
    serves the same numbers instead of restarting at zero. Each
    distinct file is counted once, at its first import; a
    duplicate-file re-import adds to ``files_already_imported`` only.

    M11 stream consumption: ``GET /stream-consumption`` (newest first,
    optional ``?group=``) and ``GET /stream-consumption/latest``
    serve the durable consume-run history recorded by
    ``stream-consume``; ``/metrics`` additionally renders per-group
    summed consumption counters. An app whose database has no recorded
    consume runs serves no stream-consumption gauges.

    M12 dead letters: ``GET /dead-letters`` (newest first, optional
    ``?group=``) and ``GET /dead-letters/latest`` serve the durable
    dead-letter history recorded by ``stream-consume`` — one row per
    poison event a completed run dead-lettered, with its errors and
    source coordinates; ``/metrics`` additionally renders per-group
    dead-letter totals. An app whose database has no recorded dead
    letters serves no dead-letter gauge.

    M13 dead-letter replays: ``POST /dead-letters/{record_id}/replay``
    re-publishes a recorded dead letter with caller-supplied field
    corrections (``{"corrections": {...}}``; empty means re-publish
    the original payload unchanged) after validating it through the
    same ``parse_event`` rules the consumer applies; the corrected
    event keeps the original event id, so the consumer's dedupe
    makes a double replay a no-op. ``GET /dead-letter-replays``
    (newest first, optional ``?dead_letter_id=`` / ``?group=``) and
    ``GET /dead-letter-replays/latest`` serve the durable replay
    history; ``/metrics`` additionally renders per-group replay
    totals. Replay requires a broker log directory configured (the
    same ``stream_log_dir`` argument / ``PHARMAFLOW_STREAM_LOG_DIR``
    env var the streaming gauges use) and returns 503 without one.

    M14 replay outcomes: ``GET /replay-outcomes`` (newest first,
    optional ``?replay_id=`` / ``?group=`` / ``?outcome=``) and
    ``GET /replay-outcomes/latest`` serve the durable outcome
    history recorded by ``stream-consume`` — one row per (replay,
    group) saying what the group's next completed consume run did
    with the re-published record (applied / duplicate /
    dead-lettered again, with the new dead-letter row id when
    applicable, and the consumption run id). ``GET
    /dead-letter-replays/{replay_id}`` returns one replay with its
    outcomes embedded; an empty outcomes list means the replay has
    not been consumed yet (pending). ``/metrics`` additionally
    renders per-group, per-outcome totals.

    M15 replay status on the listing: every replay response now
    carries an ``outcome`` field — the latest outcome for the
    replay's own group (``applied`` / ``duplicate`` /
    ``dead_lettered``), or ``"pending"`` when no outcome row exists
    yet — so ``GET /dead-letter-replays`` answers the whole queue
    in one call. The listing additionally accepts ``?outcome=`` to
    filter to one status (``pending`` included).

    M16 replay status on the dead-letter listing: every dead-letter
    response now carries ``replay_status`` — ``"replayed"`` when a
    replay exists for the dead letter's own group, ``"not_replayed"``
    otherwise — plus ``latest_replay_id`` (the newest replay's row
    id, or null), so ``GET /dead-letters`` answers the whole queue
    without a second call per letter. ``?replay_status=`` filters
    to one status; an unknown status is a 422.

    M17 replay outcome on the dead-letter listing: every
    dead-letter response now also carries ``replay_outcome`` — the
    latest replay's latest outcome for its own group
    (``"not_replayed"`` / ``"pending"`` / ``"applied"`` /
    ``"duplicate"`` / ``"dead_lettered"``) — so the listing says
    whether each letter's fix worked. ``?replay_outcome=`` filters
    to one outcome and composes with ``?replay_status=``.

    M18 dead-letter queue summary: ``GET /dead-letter-summary``
    returns one row per consumer group with the count of recorded
    dead letters in each replay-outcome bucket (``total`` plus
    ``not_replayed`` / ``pending`` / ``applied`` / ``duplicate`` /
    ``dead_lettered``), derived at read time from the same tables
    as the M17 listing so the two can never disagree; ``?group=``
    restricts to one group. ``/metrics`` additionally renders the
    same counts as ``pharmaflow_dead_letters_by_outcome_total``
    gauges, zeros included.

    M19 queue aging: each summary row also carries
    ``oldest_unresolved_at`` and
    ``oldest_unresolved_age_seconds`` — the recorded time and
    age of the group's oldest letter still awaiting a fix
    (``not_replayed`` or ``pending``), null when the group has
    none — and ``/metrics`` renders the age as a
    ``pharmaflow_dead_letter_oldest_unresolved_age_seconds``
    gauge per group with an unresolved letter.

    M20 oldest-first replay: ``POST /dead-letters/replay-oldest``
    re-publishes a group's oldest dead letter that has no replay
    for its own group yet, without the caller knowing its record
    id (body ``{"group": "...", "corrections": {...}}``; the
    group is required). A letter whose latest replay is still
    pending already has a replay in flight and is skipped, and a
    letter whose replay was dead-lettered again is superseded by
    the new dead letter that failure produced — so the endpoint
    always acts on a letter that still needs a replay. Returns
    the recorded replay (201, ``outcome`` always ``"pending"``);
    404 when the group has no unreplayed letter, 422 when the
    corrected payload still fails validation or the group is
    missing, 400 for a replay that cannot proceed, 503 when no
    broker log directory is configured.

    M21 oldest-first replay preview: ``POST
    /dead-letters/replay-oldest/preview`` is the dry run for the
    M20 endpoint — same body, same letter selection, same
    validation, but nothing is published and nothing is
    recorded. It returns the letter replay-oldest would act on,
    the original payload, the corrected payload, and whether
    that payload would pass validation (``valid`` plus
    ``validation_errors``), so a fix can be checked before it
    goes on the broker. A still-invalid payload is a 200
    preview with ``valid`` false, not an error; 404/422/400/503
    keep the M20 meanings.

    M22 replay preview by record id: ``POST
    /dead-letters/{record_id}/replay/preview`` is the dry run
    for the M13 by-id replay — same body, same original record,
    same validation, but nothing is published and nothing is
    recorded, so any recorded letter can be checked before
    replay, not only the group's oldest. Returns the same
    preview shape as M21; a still-invalid payload is a 200
    preview with ``valid`` false, not an error; 404 for an
    unknown dead-letter id, 422 when the corrections are not a
    JSON object, 400 for a preview that cannot proceed, 503
    when no broker log directory is configured.

    M23 batch replay of payload-valid letters: ``POST
    /dead-letters/replay-batch`` sweeps a group's unreplayed
    dead letters oldest first (``limit`` caps how many are
    examined) and re-publishes each whose payload already
    passes validation with no corrections — the state failures
    a fix has since resolved. Letters needing corrections are
    skipped and reported with their validation errors, not
    replayed, and one unreadable letter never aborts the
    batch. Returns the batch report (examined / replayed /
    skipped plus one entry per letter); an empty queue is a
    200 empty report, not a 404. 422 when the group is missing
    or the limit is not a positive integer, 503 when no broker
    log directory is configured.

    M24 batch replay preview: ``POST
    /dead-letters/replay-batch/preview`` is the dry run for
    the M23 endpoint — same body, same letter selection, same
    validation, but nothing is published and nothing is
    recorded. It returns ``would_replay`` / ``would_skip``
    counts plus one entry per examined letter; a
    ``would_replay`` entry carries the exact payload a real
    batch would publish, and a ``would_skip`` entry carries
    the same errors the real batch would report. An empty
    queue is a 200 empty preview; 422/503 keep the M23
    meanings.
    """
    path = Path(db_path or os.environ.get("PHARMAFLOW_DB") or "pharmaflow.db")
    store = SqliteStore(path)
    stream_dir = stream_log_dir or os.environ.get("PHARMAFLOW_STREAM_LOG_DIR")
    if stream_groups is None:
        env_groups = os.environ.get("PHARMAFLOW_STREAM_GROUPS") or ""
        stream_groups = [g.strip() for g in env_groups.split(",") if g.strip()]
    app_state_stream = (Path(stream_dir), list(stream_groups)) if stream_dir else None

    app = FastAPI(title="PharmaFlow API", version="0.21.0")
    app.state.store = store
    app.state.db_path = str(path)

    def _run_response(record):
        """Serialise a StoredPipelineRun for the /pipeline-runs endpoints.

        ``source`` tells the two recording paths apart (M25):
        ``"task-path"`` for runs recorded through the Airflow-wired
        task wrappers, ``"run-daily"`` for the local runner (M9 rows
        carry no marker, so they default to the runner's name).
        """
        return {
            "run_id": record.run_id,
            "logical_date": record.logical_date.isoformat(),
            "recorded_at": record.recorded_at,
            "succeeded": record.succeeded,
            "failed_task": record.failed_task,
            "source": record.result_dict.get("source", "run-daily"),
            "outcomes": record.result_dict.get("outcomes", []),
        }

    @app.get("/health")
    def health():
        return {
            "status": "ok",
            "service": "pharmaflow",
            "db": str(path),
            "inventory_skus": len(store.inventory),
        }

    @app.get("/imports")
    def imports():
        return [
            {
                "timestamp": e.timestamp, "action": e.action,
                "source_file": e.source_file, "file_hash": e.file_hash,
                "details": e.details,
            }
            for e in store.audit.entries
        ]

    @app.post("/imports")
    async def create_import(file: UploadFile = File(...)):
        """Upload CSV bytes (multipart ``file``) → ingest result.

        Ingestion is idempotent: re-posting the identical bytes returns
        ``already_imported=True`` and changes no inventory.
        """
        data = await file.read()
        source = file.filename or "upload.csv"
        try:
            result = ingest_bytes(data, source, store)
        except ValueError as exc:
            from fastapi import HTTPException

            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {
            "source_file": result.source_file, "file_hash": result.file_hash,
            "kind": result.kind, "rows_in": result.rows_in,
            "rows_valid": result.rows_valid,
            "rows_quarantined": result.rows_quarantined,
            "duplicates_skipped": result.duplicates_skipped,
            "already_imported": result.already_imported,
        }

    @app.get("/inventory")
    def inventory():
        return [
            {
                "sku": r.sku, "product_name": r.product_name,
                "quantity_on_hand": r.quantity_on_hand,
                "reorder_point": r.reorder_point, "unit_cost": r.unit_cost,
                "expiry_date": str(r.expiry_date) if r.expiry_date else None,
                "supplier": r.supplier, "batch": r.batch,
            }
            for r in sorted(store.inventory.values(), key=lambda r: r.sku)
        ]

    @app.get("/alerts")
    def alerts(today: str | None = Query(default=None)):
        """Low-stock / expiry alerts. ``?today=YYYY-MM-DD`` pins the
        reference date (deterministic tests / reports); default today."""
        ref = date.fromisoformat(today) if today else date.today()
        return [
            {
                "sku": a.sku, "product_name": a.product_name, "kind": a.kind,
                "message": a.message, "quantity_on_hand": a.quantity_on_hand,
                "reorder_point": a.reorder_point,
                "expiry_date": str(a.expiry_date) if a.expiry_date else None,
                "days_until_expiry": a.days_until_expiry,
            }
            for a in generate_alerts(store.inventory, today=ref)
        ]

    @app.get("/reconciliation")
    def reconciliation(expected: str = ""):
        """expected as sku=qty,sku=qty, e.g. ?expected=MED-001=110,MED-002=8"""
        exp: dict[str, int] = {}
        for part in filter(None, expected.split(",")):
            k, v = part.split("=")
            exp[k.strip()] = int(v)
        actual = {k: v.quantity_on_hand for k, v in store.inventory.items()}
        return [
            {
                "sku": d.sku, "kind": d.kind, "expected": d.expected,
                "actual": d.actual, "difference": d.difference,
                "severity": d.severity, "message": d.message,
            }
            for d in reconcile(exp, actual)
        ]

    @app.get("/data-quality")
    def data_quality():
        return build_report(store).as_dict()

    @app.get("/pipeline-runs")
    def pipeline_runs(limit: int = Query(default=20, ge=1, le=100)):
        """Recorded daily-pipeline runs, newest first (M9).

        Every completed ``run-daily`` execution is appended — successes,
        failures, and re-runs of the same logical date — so this is the
        run history, not just the last outcome.
        """
        return [_run_response(r) for r in store.list_pipeline_runs(limit=limit)]

    @app.get("/pipeline-runs/latest")
    def pipeline_runs_latest():
        """The most recently recorded run, or 404 when none exists yet."""
        from fastapi import HTTPException

        record = store.latest_pipeline_run()
        if record is None:
            raise HTTPException(status_code=404, detail="no pipeline runs recorded")
        return _run_response(record)

    @app.post("/pipeline-runs/prune")
    def pipeline_runs_prune(payload: dict | None = None):
        """Prune old pipeline runs, keeping the newest per source (M27).

        Body: ``{"keep_per_source": 10, "dry_run": false}`` — the
        newest ``keep_per_source`` runs of each source (``"run-daily"``
        and ``"task-path"``) are kept and the rest are deleted, so
        the unbounded run history can be trimmed without ever
        removing the latest run of a source (that is also the run
        ``/pipeline-runs/latest`` serves and ``/metrics`` labels its
        gauges with). ``keep_per_source`` defaults to 10 and clamps
        to 100; ``dry_run`` reports what would be pruned without
        deleting anything. Returns the prune report: ``pruned`` /
        ``kept`` plus per-source ``kept`` / ``pruned`` /
        ``pruned_ids``. 422 when ``keep_per_source`` is not a
        positive integer.
        """
        from fastapi import HTTPException

        body = payload or {}
        keep = body.get("keep_per_source", 10)
        if (not isinstance(keep, int) or isinstance(keep, bool)
                or keep < 1):
            raise HTTPException(
                status_code=422,
                detail="keep_per_source must be a positive integer")
        dry_run = body.get("dry_run", False)
        if not isinstance(dry_run, bool):
            raise HTTPException(
                status_code=422, detail="dry_run must be a boolean")
        return store.prune_pipeline_runs(
            keep_per_source=keep, dry_run=dry_run)

    @app.get("/stream-consumption")
    def stream_consumption(group: str | None = Query(default=None),
                           limit: int = Query(default=20, ge=1, le=100)):
        """Recorded stream-consume runs, newest first (M11).

        Every *completed* ``stream-consume`` execution is appended —
        including no-op catch-ups (read=0) and re-runs after a crash
        (whose duplicates column shows the redelivery). A run
        interrupted mid-consume is never recorded.
        """
        return [
            {
                "run_id": r.run_id, "group": r.group, "topic": r.topic,
                "records_read": r.records_read, "applied": r.applied,
                "duplicates": r.duplicates, "dlq": r.dlq,
                "lag_before": r.lag_before, "lag_after": r.lag_after,
                "recorded_at": r.recorded_at,
            }
            for r in store.list_stream_consumption(group=group, limit=limit)
        ]

    @app.get("/stream-consumption/latest")
    def stream_consumption_latest(group: str | None = Query(default=None)):
        """The most recently recorded consume run, or 404 when none exists."""
        from fastapi import HTTPException

        record = store.latest_stream_consumption(group=group)
        if record is None:
            raise HTTPException(status_code=404,
                                detail="no stream consumption runs recorded")
        return {
            "run_id": record.run_id, "group": record.group, "topic": record.topic,
            "records_read": record.records_read, "applied": record.applied,
            "duplicates": record.duplicates, "dlq": record.dlq,
            "lag_before": record.lag_before, "lag_after": record.lag_after,
            "recorded_at": record.recorded_at,
        }

    def _dead_letter_response(record, replay=None, outcome=None):
        """Serialise a StoredDeadLetter for the dead-letter endpoints.

        M16: ``replay`` is the letter's latest replay for its own
        group (from ``store.latest_replays_for_dead_letters``), or
        ``None`` when it has not been replayed. ``replay_status``
        is ``"replayed"`` / ``"not_replayed"`` and
        ``latest_replay_id`` is the newest replay's row id (or
        null).

        M17: ``outcome`` is that latest replay's latest outcome
        for its own group (from
        ``store.latest_replay_outcomes_for_dead_letters``), or
        ``None`` when the replay has not been consumed yet.
        ``replay_outcome`` is ``"not_replayed"`` (no replay),
        ``"pending"`` (replayed, not consumed yet), or the
        outcome itself — ``"applied"`` / ``"duplicate"`` /
        ``"dead_lettered"`` — so one call tells the operator
        whether the fix worked.
        """
        if replay is None:
            replay_outcome = "not_replayed"
        elif outcome is None:
            replay_outcome = "pending"
        else:
            replay_outcome = outcome.outcome
        return {
            "record_id": record.record_id, "group": record.group,
            "event_id": record.event_id, "errors": record.errors,
            "topic": record.topic, "partition": record.partition,
            "offset": record.offset, "recorded_at": record.recorded_at,
            "replay_status": "replayed" if replay is not None else "not_replayed",
            "latest_replay_id": replay.replay_id if replay is not None else None,
            "replay_outcome": replay_outcome,
        }

    @app.get("/dead-letters")
    def dead_letters(group: str | None = Query(default=None),
                     replay_status: str | None = Query(default=None),
                     replay_outcome: str | None = Query(default=None),
                     limit: int = Query(default=20, ge=1, le=100)):
        """Recorded dead letters, newest first (M12, M16, M17).

        One row per poison event a *completed* ``stream-consume`` run
        dead-lettered: the consumer group, the event id (possibly
        empty for a malformed record), the validation errors, and the
        source topic/partition/offset where the poison record sits in
        the broker log. A run interrupted mid-consume records nothing.

        M16: each row carries ``replay_status`` (``"replayed"`` /
        ``"not_replayed"`` for the letter's own group) and
        ``latest_replay_id`` (null when not replayed), so one call
        answers the whole queue. ``?replay_status=`` filters to one
        status; an unknown status is a 422.

        M17: each row also carries ``replay_outcome`` — the latest
        replay's latest outcome for its own group
        (``"not_replayed"`` / ``"pending"`` / ``"applied"`` /
        ``"duplicate"`` / ``"dead_lettered"``) — so one call also
        says whether the fix worked. ``?replay_outcome=`` filters
        to one outcome; an unknown value is a 422.
        """
        from fastapi import HTTPException

        if replay_status is not None and replay_status not in (
                "replayed", "not_replayed"):
            raise HTTPException(
                status_code=422,
                detail="replay_status must be one of replayed / not_replayed")
        if replay_outcome is not None and replay_outcome not in (
                "not_replayed", "pending", "applied", "duplicate",
                "dead_lettered"):
            raise HTTPException(
                status_code=422,
                detail="replay_outcome must be one of not_replayed / "
                       "pending / applied / duplicate / dead_lettered")
        letters = store.list_dead_letters(group=group, limit=limit)
        pairs = store.latest_replay_outcomes_for_dead_letters(letters)
        rows = [
            _dead_letter_response(r, replay=pairs.get(r.record_id, (None, None))[0],
                                  outcome=pairs.get(r.record_id, (None, None))[1])
            for r in letters
        ]
        if replay_status is not None:
            rows = [row for row in rows if row["replay_status"] == replay_status]
        if replay_outcome is not None:
            rows = [row for row in rows if row["replay_outcome"] == replay_outcome]
        return rows

    @app.get("/dead-letters/latest")
    def dead_letters_latest(group: str | None = Query(default=None)):
        """The most recently recorded dead letter, or 404 when none exists."""
        from fastapi import HTTPException

        record = store.latest_dead_letter(group=group)
        if record is None:
            raise HTTPException(status_code=404,
                                detail="no dead letters recorded")
        pairs = store.latest_replay_outcomes_for_dead_letters([record])
        replay, outcome = pairs.get(record.record_id, (None, None))
        return _dead_letter_response(record, replay=replay, outcome=outcome)

    @app.get("/dead-letter-summary")
    def dead_letter_summary(group: str | None = Query(default=None)):
        """Dead-letter queue counts per consumer group, by replay outcome (M18).

        One row per group that has recorded dead letters:
        ``total`` plus the count in each replay-outcome bucket
        (``not_replayed`` / ``pending`` / ``applied`` /
        ``duplicate`` / ``dead_lettered``) — the aggregate view
        the per-letter listing cannot give ("how many letters are
        still awaiting a fix, per group"). The counts are derived
        at read time from the same tables as the M17 listing, so
        the summary and the listing can never disagree; zeros are
        included, so a group with nothing pending reads as zeros,
        not as a missing row. ``?group=`` restricts to one group;
        an unknown group (or an empty store) returns ``[]``.

        M19 — queue aging: each row also carries
        ``oldest_unresolved_at`` (the ``recorded_at`` of the
        group's oldest letter still awaiting a fix —
        ``not_replayed`` or ``pending`` — or null when the group
        has none) and ``oldest_unresolved_age_seconds`` (whole
        seconds from that timestamp to now, or null with it), so
        an operator can see how long the oldest unfixed poison
        event has been waiting. A ``dead_lettered`` letter does
        not count as unresolved: its replay failed again, and
        the new dead letter that failure produced is the
        unresolved one.
        """
        summary = store.dead_letter_queue_summary(group=group)
        return [
            {"group": g, **summary[g]}
            for g in sorted(summary)
        ]

    def _replay_response(replay, outcome=None):
        """Serialise a DeadLetterReplay for the replay endpoints.

        M15: ``outcome`` is the replay's latest outcome for its own
        group (``applied`` / ``duplicate`` / ``dead_lettered``), or
        ``"pending"`` when no outcome row exists yet — the replay
        has not been consumed. Callers pass the outcome from
        ``store.latest_outcomes_for_replays``; a fresh replay (the
        POST response) is always pending.
        """
        return {
            "replay_id": replay.replay_id,
            "dead_letter_id": replay.dead_letter_id,
            "group": replay.group, "event_id": replay.event_id,
            "topic": replay.topic, "partition": replay.partition,
            "offset": replay.offset,
            "corrected_event": replay.corrected_event,
            "replayed_at": replay.replayed_at,
            "outcome": outcome.outcome if outcome is not None else "pending",
        }

    @app.post("/dead-letters/{record_id}/replay", status_code=201)
    def dead_letter_replay(record_id: int, payload: dict | None = None):
        """Re-publish a recorded dead letter with corrections (M13).

        Body: ``{"corrections": {...}}`` — field overrides applied on
        top of the original payload (empty/omitted re-publishes the
        original unchanged). The corrected event is validated through
        the same ``parse_event`` rules the consumer applies and keeps
        the original event id, so a double replay is deduplicated by
        the consumer. Returns the recorded replay, including the
        broker coordinates of the re-published record. 404 for an
        unknown dead-letter id, 422 when the corrected payload still
        fails validation, 400 for a replay that cannot proceed
        (e.g. a correction changing the event id, or the original
        record missing from the broker log), 503 when no broker log
        directory is configured (``PHARMAFLOW_STREAM_LOG_DIR``).
        """
        from fastapi import HTTPException

        from pharmaflow.streaming import EventValidationError, replay_dead_letter

        if app_state_stream is None:
            raise HTTPException(
                status_code=503,
                detail="dead-letter replay requires a broker log directory "
                       "(set PHARMAFLOW_STREAM_LOG_DIR)")
        log_dir, _groups = app_state_stream
        body = payload or {}
        corrections = body.get("corrections")
        if corrections is not None and not isinstance(corrections, dict):
            raise HTTPException(status_code=422,
                                detail="corrections must be a JSON object")
        try:
            replay = replay_dead_letter(
                log_dir, path, record_id,
                corrections=corrections,
                group=body.get("group"),
            )
        except EventValidationError as exc:
            raise HTTPException(status_code=422, detail=exc.errors) from exc
        except ValueError as exc:
            msg = str(exc)
            if msg.startswith("no dead letter recorded"):
                raise HTTPException(status_code=404, detail=msg) from exc
            raise HTTPException(status_code=400, detail=msg) from exc
        return _replay_response(replay)

    @app.post("/dead-letters/{record_id}/replay/preview")
    def dead_letter_replay_preview(record_id: int,
                                   payload: dict | None = None):
        """Preview a replay by id, publishing nothing (M22).

        Body: ``{"corrections": {...}}`` — the same body as
        ``POST /dead-letters/{record_id}/replay``. The original
        record read back, the corrections applied, and the
        validation run are exactly the M13 ones; the difference
        is that nothing is published to the broker and nothing
        is recorded, so the letter stays replayable. Returns
        the preview: the dead letter (id, source coordinates,
        the errors that dead-lettered it), the original payload,
        the corrected payload, and ``valid`` plus
        ``validation_errors``. When ``valid`` is true the
        corrected payload is exactly what a real replay would
        publish; when false it is the attempted overlay and the
        errors say why it would fail — a still-invalid payload
        is a 200 preview, not an error. 404 for an unknown
        dead-letter id, 422 when the corrections are not a JSON
        object, 400 for a preview that cannot proceed (e.g. the
        original record missing from the broker log), 503 when
        no broker log directory is configured
        (``PHARMAFLOW_STREAM_LOG_DIR``).
        """
        from fastapi import HTTPException

        from pharmaflow.streaming import preview_dead_letter_replay

        if app_state_stream is None:
            raise HTTPException(
                status_code=503,
                detail="dead-letter replay requires a broker log directory "
                       "(set PHARMAFLOW_STREAM_LOG_DIR)")
        log_dir, _groups = app_state_stream
        body = payload or {}
        corrections = body.get("corrections")
        if corrections is not None and not isinstance(corrections, dict):
            raise HTTPException(status_code=422,
                                detail="corrections must be a JSON object")
        try:
            preview = preview_dead_letter_replay(
                log_dir, path, record_id,
                corrections=corrections,
                group=body.get("group"),
            )
        except ValueError as exc:
            msg = str(exc)
            if msg.startswith("no dead letter recorded"):
                raise HTTPException(status_code=404, detail=msg) from exc
            raise HTTPException(status_code=400, detail=msg) from exc
        return preview.to_dict()

    @app.post("/dead-letters/replay-oldest", status_code=201)
    def dead_letter_replay_oldest(payload: dict | None = None):
        """Re-publish a group's oldest unreplayed dead letter (M20).

        Body: ``{"group": "...", "corrections": {...}}`` — the
        group is required; corrections are field overrides applied
        on top of the original payload (empty/omitted re-publishes
        the original unchanged). The letter chosen is the group's
        oldest recorded dead letter with no replay for its own
        group yet; a letter whose latest replay is still pending
        already has a replay in flight and is skipped, and a
        letter whose replay was dead-lettered again is superseded
        by the new dead letter that failure produced. Returns the
        recorded replay, including the dead letter it fixed and
        the broker coordinates of the re-published record.
        404 when the group has no unreplayed letter, 422 when the
        group is missing, the corrections are not a JSON object,
        or the corrected payload still fails validation, 400 for
        a replay that cannot proceed (e.g. a correction changing
        the event id, or the original record missing from the
        broker log), 503 when no broker log directory is
        configured (``PHARMAFLOW_STREAM_LOG_DIR``).
        """
        from fastapi import HTTPException

        from pharmaflow.streaming import (
            EventValidationError,
            replay_oldest_dead_letter,
        )

        if app_state_stream is None:
            raise HTTPException(
                status_code=503,
                detail="dead-letter replay requires a broker log directory "
                       "(set PHARMAFLOW_STREAM_LOG_DIR)")
        log_dir, _groups = app_state_stream
        body = payload or {}
        group = body.get("group")
        if not isinstance(group, str) or not group.strip():
            raise HTTPException(status_code=422,
                                detail="group is required")
        corrections = body.get("corrections")
        if corrections is not None and not isinstance(corrections, dict):
            raise HTTPException(status_code=422,
                                detail="corrections must be a JSON object")
        try:
            replay = replay_oldest_dead_letter(
                log_dir, path, group.strip(),
                corrections=corrections,
            )
        except EventValidationError as exc:
            raise HTTPException(status_code=422, detail=exc.errors) from exc
        except ValueError as exc:
            msg = str(exc)
            if msg.startswith("no unreplayed dead letter"):
                raise HTTPException(status_code=404, detail=msg) from exc
            raise HTTPException(status_code=400, detail=msg) from exc
        return _replay_response(replay)

    @app.post("/dead-letters/replay-oldest/preview")
    def dead_letter_replay_oldest_preview(payload: dict | None = None):
        """Preview a group's oldest-first replay, publishing nothing (M21).

        Body: ``{"group": "...", "corrections": {...}}`` — the
        same body as ``POST /dead-letters/replay-oldest``. The
        letter selected, the original record read back, the
        corrections applied, and the validation run are exactly
        the M20 ones; the difference is that nothing is published
        to the broker and nothing is recorded, so the letter
        stays the replay-oldest candidate. Returns the preview:
        the dead letter (id, source coordinates, the errors that
        dead-lettered it), the original payload, the corrected
        payload, and ``valid`` plus ``validation_errors``. When
        ``valid`` is true the corrected payload is exactly what
        a real replay would publish; when false it is the
        attempted overlay and the errors say why it would fail —
        a still-invalid payload is a 200 preview, not an error.
        404 when the group has no unreplayed letter, 422 when
        the group is missing or the corrections are not a JSON
        object, 400 for a preview that cannot proceed (e.g. the
        original record missing from the broker log), 503 when
        no broker log directory is configured
        (``PHARMAFLOW_STREAM_LOG_DIR``).
        """
        from fastapi import HTTPException

        from pharmaflow.streaming import preview_oldest_dead_letter_replay

        if app_state_stream is None:
            raise HTTPException(
                status_code=503,
                detail="dead-letter replay requires a broker log directory "
                       "(set PHARMAFLOW_STREAM_LOG_DIR)")
        log_dir, _groups = app_state_stream
        body = payload or {}
        group = body.get("group")
        if not isinstance(group, str) or not group.strip():
            raise HTTPException(status_code=422,
                                detail="group is required")
        corrections = body.get("corrections")
        if corrections is not None and not isinstance(corrections, dict):
            raise HTTPException(status_code=422,
                                detail="corrections must be a JSON object")
        try:
            preview = preview_oldest_dead_letter_replay(
                log_dir, path, group.strip(),
                corrections=corrections,
            )
        except ValueError as exc:
            msg = str(exc)
            if msg.startswith("no unreplayed dead letter"):
                raise HTTPException(status_code=404, detail=msg) from exc
            raise HTTPException(status_code=400, detail=msg) from exc
        return preview.to_dict()

    @app.post("/dead-letters/replay-batch")
    def dead_letter_replay_batch(payload: dict | None = None):
        """Replay a group's payload-valid unreplayed letters (M23).

        Body: ``{"group": "...", "limit": 20}`` — the group is
        required; ``limit`` caps how many unreplayed letters are
        examined, oldest first (default 20, max 100). Each
        examined letter whose payload already passes validation
        with no corrections is re-published unchanged through
        the same path as a single replay; letters needing
        corrections are skipped and reported with their
        validation errors, and a letter that cannot be read
        back from the broker is skipped with that error, so one
        bad letter never aborts the batch. Returns the batch
        report: ``examined`` / ``replayed`` / ``skipped`` plus
        one entry per letter (``replayed`` entries name the
        recorded replay and its broker coordinates). An empty
        queue is a 200 empty report. 422 when the group is
        missing or the limit is not a positive integer, 503
        when no broker log directory is configured
        (``PHARMAFLOW_STREAM_LOG_DIR``).
        """
        from fastapi import HTTPException

        from pharmaflow.streaming import replay_valid_dead_letters

        if app_state_stream is None:
            raise HTTPException(
                status_code=503,
                detail="dead-letter replay requires a broker log directory "
                       "(set PHARMAFLOW_STREAM_LOG_DIR)")
        log_dir, _groups = app_state_stream
        body = payload or {}
        group = body.get("group")
        if not isinstance(group, str) or not group.strip():
            raise HTTPException(status_code=422,
                                detail="group is required")
        limit = body.get("limit", 20)
        if (not isinstance(limit, int) or isinstance(limit, bool)
                or limit < 1):
            raise HTTPException(
                status_code=422,
                detail="limit must be a positive integer")
        result = replay_valid_dead_letters(
            log_dir, path, group.strip(), limit=limit)
        return result.to_dict()

    @app.post("/dead-letters/replay-batch/preview")
    def dead_letter_replay_batch_preview(payload: dict | None = None):
        """Preview a batch replay without publishing anything (M24).

        Body: ``{"group": "...", "limit": 20}`` — the same body
        as ``POST /dead-letters/replay-batch``. The letters
        selected, the original records read back, and the
        validation run are exactly the M23 ones; the difference
        is that nothing is published to the broker and nothing
        is recorded, so every examined letter stays a candidate
        for the real batch. Returns the preview report:
        ``examined`` / ``would_replay`` / ``would_skip`` plus
        one entry per letter (a ``would_replay`` entry carries
        the exact payload a real batch would publish; a
        ``would_skip`` entry carries the same errors the real
        batch would report). An empty queue is a 200 empty
        preview. 422 when the group is missing or the limit is
        not a positive integer, 503 when no broker log
        directory is configured (``PHARMAFLOW_STREAM_LOG_DIR``).
        """
        from fastapi import HTTPException

        from pharmaflow.streaming import preview_batch_replay

        if app_state_stream is None:
            raise HTTPException(
                status_code=503,
                detail="dead-letter replay requires a broker log directory "
                       "(set PHARMAFLOW_STREAM_LOG_DIR)")
        log_dir, _groups = app_state_stream
        body = payload or {}
        group = body.get("group")
        if not isinstance(group, str) or not group.strip():
            raise HTTPException(status_code=422,
                                detail="group is required")
        limit = body.get("limit", 20)
        if (not isinstance(limit, int) or isinstance(limit, bool)
                or limit < 1):
            raise HTTPException(
                status_code=422,
                detail="limit must be a positive integer")
        result = preview_batch_replay(
            log_dir, path, group.strip(), limit=limit)
        return result.to_dict()

    @app.get("/dead-letter-replays")
    def dead_letter_replays(dead_letter_id: int | None = Query(default=None),
                            group: str | None = Query(default=None),
                            outcome: str | None = Query(default=None),
                            limit: int = Query(default=20, ge=1, le=100)):
        """Recorded dead-letter replays, newest first (M13, M15).

        One row per corrected re-publish: which dead letter it fixed,
        the group, the (unchanged) event id, the corrected payload as
        published, and the broker coordinates of the re-published
        record. Replaying the same dead letter twice appends two
        rows; the consumer's event-id dedupe is what makes the
        second copy a no-op.

        M15: each row carries ``outcome`` — the latest outcome for
        the replay's own group (``applied`` / ``duplicate`` /
        ``dead_lettered``), or ``"pending"`` when the replay has not
        been consumed yet — so one call answers the whole queue.
        ``?outcome=`` filters to one status (``pending`` included);
        an unknown status is a 422.
        """
        from fastapi import HTTPException

        if outcome is not None and outcome not in (
                "pending", "applied", "duplicate", "dead_lettered"):
            raise HTTPException(
                status_code=422,
                detail="outcome must be one of pending / applied / "
                       "duplicate / dead_lettered")
        replays = store.list_dead_letter_replays(
            dead_letter_id=dead_letter_id, group=group, limit=limit)
        statuses = store.latest_outcomes_for_replays(replays)
        rows = [
            _replay_response(r, outcome=statuses.get(r.replay_id))
            for r in replays
        ]
        if outcome is not None:
            rows = [row for row in rows if row["outcome"] == outcome]
        return rows

    @app.get("/dead-letter-replays/latest")
    def dead_letter_replays_latest(dead_letter_id: int | None = Query(default=None),
                                   group: str | None = Query(default=None)):
        """The most recently recorded replay, or 404 when none exists."""
        from fastapi import HTTPException

        record = store.latest_dead_letter_replay(
            dead_letter_id=dead_letter_id, group=group)
        if record is None:
            raise HTTPException(status_code=404,
                                detail="no dead-letter replays recorded")
        statuses = store.latest_outcomes_for_replays([record])
        return _replay_response(record, outcome=statuses.get(record.replay_id))

    def _outcome_response(outcome):
        """Serialise a StoredReplayOutcome for the outcome endpoints."""
        return {
            "outcome_id": outcome.outcome_id,
            "replay_id": outcome.replay_id,
            "dead_letter_id": outcome.dead_letter_id,
            "group": outcome.group,
            "event_id": outcome.event_id,
            "outcome": outcome.outcome,
            "new_dead_letter_id": outcome.new_dead_letter_id,
            "consumption_run_id": outcome.consumption_run_id,
            "recorded_at": outcome.recorded_at,
        }

    @app.get("/dead-letter-replays/{replay_id}")
    def dead_letter_replay_one(replay_id: int):
        """One recorded replay, with its outcomes embedded (M14).

        ``outcomes`` is empty while the replay has not been consumed
        yet (pending) — a replay's outcome is recorded by the next
        completed ``stream-consume`` run for its group, not at
        replay time. M15: the ``outcome`` field carries the same
        status as a scalar (``"pending"`` while the list is empty),
        so callers need not inspect the list. A ``dead_lettered``
        outcome carries the new dead-letter row id, so the chain
        dead letter -> replay -> outcome -> new dead letter is
        traversable from this one response.
        """
        from fastapi import HTTPException

        record = store.get_dead_letter_replay(replay_id)
        if record is None:
            raise HTTPException(
                status_code=404,
                detail=f"no dead-letter replay recorded with id {replay_id}")
        statuses = store.latest_outcomes_for_replays([record])
        body = _replay_response(
            record, outcome=statuses.get(record.replay_id))
        body["outcomes"] = [
            _outcome_response(o)
            for o in store.list_replay_outcomes(replay_id=replay_id)
        ]
        return body

    @app.get("/replay-outcomes")
    def replay_outcomes(replay_id: int | None = Query(default=None),
                        group: str | None = Query(default=None),
                        outcome: str | None = Query(default=None),
                        limit: int = Query(default=20, ge=1, le=100)):
        """Recorded replay outcomes, newest first (M14).

        One row per (replay, group): what the group's next completed
        consume run did with the re-published record — applied,
        duplicate, or dead-lettered again. A replay with no row here
        has not been consumed yet. ``outcome`` filters to one of
        ``applied`` / ``duplicate`` / ``dead_lettered``.
        """
        return [
            _outcome_response(o)
            for o in store.list_replay_outcomes(
                replay_id=replay_id, group=group, outcome=outcome,
                limit=limit)
        ]

    @app.get("/replay-outcomes/latest")
    def replay_outcomes_latest(replay_id: int | None = Query(default=None),
                               group: str | None = Query(default=None)):
        """The most recently recorded replay outcome, or 404 when none exists."""
        from fastapi import HTTPException

        record = store.latest_replay_outcome(replay_id=replay_id, group=group)
        if record is None:
            raise HTTPException(status_code=404,
                                detail="no replay outcomes recorded")
        return _outcome_response(record)

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics():
        # M10: ingestion counters are derived from the persisted record,
        # so they survive process restarts (the old per-process
        # store.metrics reset to zero on every restart).
        text = durable_metrics(store).render_prometheus()
        if app_state_stream is not None:
            log_dir, groups = app_state_stream
            if log_dir.exists():
                from pharmaflow.observability import (
                    render_streaming_prometheus,
                    snapshot_streaming,
                )
                from pharmaflow.streaming import FileLogBroker

                broker = FileLogBroker(log_dir)
                text += render_streaming_prometheus(
                    snapshot_streaming(broker, groups))
        # M9: pipeline gauges describe the last *stored* run, labelled
        # with its logical date, so they survive process restarts. No
        # stored run yet -> no pipeline gauges (same as before M9).
        latest = store.latest_pipeline_run()
        if latest is not None:
            from pharmaflow.observability import render_pipeline_prometheus
            from pharmaflow.orchestration import PipelineResult

            text += render_pipeline_prometheus(
                PipelineResult.from_dict(latest.result_dict),
                logical_date=latest.logical_date,
                runs_total=store.count_pipeline_runs(),
                source=latest.result_dict.get("source", "run-daily"),
            )
        # M11: stream-consumption gauges sum over recorded, completed
        # consume runs, per group — so they survive process restarts.
        # No recorded runs yet -> no stream-consumption gauges (same
        # as the M9 pipeline gauges above). Live lag/DLQ still come
        # from the broker snapshot rendered above.
        if store.count_stream_consumption() > 0:
            from pharmaflow.observability import (
                render_stream_consumption_prometheus,
            )

            text += render_stream_consumption_prometheus(
                store.stream_consumption_totals_by_group()
            )
        # M12: dead-letter totals count poison events dead-lettered by
        # completed, recorded consume runs, per group. No recorded dead
        # letters yet -> no dead-letter gauge. The live DLQ size still
        # comes from the broker snapshot rendered above.
        if store.count_dead_letters() > 0:
            from pharmaflow.observability import render_dead_letters_prometheus

            text += render_dead_letters_prometheus(
                store.dead_letter_totals_by_group()
            )
        # M13: replay totals count corrected re-publishes of recorded
        # dead letters, per group. No recorded replays yet -> no
        # replay gauge. This gauge says the event was re-published,
        # not that it was applied — application is decided by the
        # next consume run and shows up in the consumption gauges.
        if store.count_dead_letter_replays() > 0:
            from pharmaflow.observability import (
                render_dead_letter_replays_prometheus,
            )

            text += render_dead_letter_replays_prometheus(
                store.dead_letter_replay_totals_by_group()
            )
        # M14: replay-outcome totals count, per group and per outcome,
        # what the next completed consume run did with each
        # re-published replay. No recorded outcomes yet -> no outcome
        # gauge. A replay with no outcome row (not consumed yet)
        # contributes to no count here.
        if store.count_replay_outcomes() > 0:
            from pharmaflow.observability import (
                render_replay_outcomes_prometheus,
            )

            text += render_replay_outcomes_prometheus(
                store.replay_outcome_totals_by_group()
            )
        # M18: the queue summary counts recorded dead letters per
        # group and replay outcome (not_replayed / pending /
        # applied / duplicate / dead_lettered), derived at read
        # time from the same tables as the listing — so the gauge
        # and the listing agree. No recorded dead letters yet ->
        # no queue-summary gauge. Zeros are rendered per group,
        # so "nothing pending" is a fact, not missing data.
        if store.count_dead_letters() > 0:
            from pharmaflow.observability import (
                render_dead_letter_queue_summary_prometheus,
            )

            text += render_dead_letter_queue_summary_prometheus(
                store.dead_letter_queue_summary()
            )
        return text

    return app


app = create_app()
