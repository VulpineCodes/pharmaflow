"""Task-path pipeline-run recording — M25.

The problem M25 solves: under Airflow, the DAG's three tasks run as
separate ``PythonOperator`` executions — there is no single
``run_daily`` call, so the M9 run history never saw Airflow-executed
runs. The fix is a shared recorder both paths use:

* ``orchestration.execute_task_with_retries`` — the retry loop, shared
  with ``run_daily`` (same semantics: ``retries=2`` means up to 3
  attempts; a task that exhausts its retries fails and aborts the
  pipeline). It lives in ``orchestration`` so both paths import one
  implementation.
* :func:`begin_task_path_run` / :func:`record_task_outcome` — the
  store-side recorder. One row per logical date, keyed by the
  ``"source": "task-path"`` marker in the stored ``PipelineResult``
  payload (no schema change, still version 6): the first task of a
  dag run creates the row, each task records its outcome into it as
  it completes, and a retried task's latest outcome replaces its
  earlier one — which is the Airflow semantic (a retry supersedes
  the failed attempt; a backfill re-run of the same logical date
  reuses the row rather than appending a second history entry for
  the same dag run). ``run_daily`` keeps its own append-a-row
  semantics (M9), so the two histories coexist and are told apart
  by the ``source`` marker.
* :func:`recorded_ingest_task` / :func:`recorded_transform_task` /
  :func:`recorded_report_task` — the callables the Airflow DAG wires
  (see ``airflow/dags/pharmaflow_daily.py``). Each resolves its
  logical date from the Airflow context (``logical_date`` or ``ds``),
  an explicit argument, or today; runs its task callable with
  retries; records the outcome; and returns the task's result dict.
  A task that exhausts its retries records the failure and then
  re-raises, so Airflow marks the task failed. Downstream tasks
  never run under Airflow (the DAG edges enforce it); the local
  simulator records them as ``skipped`` for parity with
  ``run_daily``.
* :func:`run_task_path` — the local simulation of the Airflow path:
  it drives the three recorded wrappers in DAG order, each as a
  separate invocation, against a real database. It is how the path
  is tested and demonstrated without an Airflow server; no Airflow
  execution is claimed.

Honest limits, unchanged from M3: the DAG file itself is wiring
only and is not claimed as executed — the callables it wires are,
via this module and its tests.
"""
from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

from .orchestration import (
    PipelineResult,
    TaskOutcome,
    execute_task_with_retries,
    ingest_task,
    report_task,
    transform_task,
)
from .sqlite_store import SqliteStore

TASK_PATH_SOURCE = "task-path"
DEFAULT_FILES = ("inventory.csv", "sales.csv")


def resolve_logical_date(logical_date=None, context: dict | None = None) -> date:
    """Resolve a run's logical date: explicit arg, Airflow context, today.

    Airflow passes ``logical_date`` (a datetime) or ``ds``
    (a ``YYYY-MM-DD`` string) in the task context; either is accepted.
    An explicit ``logical_date`` argument wins over the context, and
    both win over today. A ``datetime`` is reduced to its date.
    """
    if logical_date is not None:
        return logical_date.date() if isinstance(logical_date, datetime) else logical_date
    ctx = context or {}
    if ctx.get("logical_date") is not None:
        value = ctx["logical_date"]
        return value.date() if isinstance(value, datetime) else value
    if ctx.get("ds"):
        return date.fromisoformat(str(ctx["ds"]))
    return date.today()


def begin_task_path_run(store: SqliteStore, logical_date: date) -> int:
    """Get-or-create the task-path run row for a logical date.

    A re-run (retry, backfill) of the same dag run reuses the row, so
    one logical date has at most one task-path history entry. The row
    starts with no outcomes and ``succeeded`` false; outcomes are
    appended by :func:`record_task_outcome` as tasks complete.
    """
    existing = store.find_task_path_run_id(logical_date)
    if existing is not None:
        return existing
    payload = {
        "logical_date": logical_date.isoformat(),
        "outcomes": [],
        "source": TASK_PATH_SOURCE,
    }
    return store.record_pipeline_run(payload)


def record_task_outcome(store: SqliteStore, run_id: int, outcome: TaskOutcome) -> None:
    """Record one task's outcome into a task-path run row.

    The outcome replaces any earlier outcome for the same task name
    (a retried task's latest attempt is what counts) and is appended
    otherwise. ``succeeded`` / ``failed_task`` on the row are
    recomputed from the full outcome list, so the row always reflects
    the latest state of the run. Raises ``KeyError`` for an unknown
    run id rather than silently losing the outcome.
    """
    run = store.get_pipeline_run(run_id)
    if run is None:
        raise KeyError(f"no pipeline run with id {run_id}")
    outcomes = list(run.result_dict.get("outcomes", []))
    replaced = False
    for i, existing in enumerate(outcomes):
        if existing.get("name") == outcome.name:
            outcomes[i] = outcome.to_dict()
            replaced = True
            break
    if not replaced:
        outcomes.append(outcome.to_dict())
    payload = dict(run.result_dict)
    payload["outcomes"] = outcomes
    payload["source"] = TASK_PATH_SOURCE
    store.update_pipeline_run(run_id, payload)


def _recorded(task_name: str, task_fn, db_path, logical_date=None,
              retries: int = 2, run_id: int | None = None,
              **context) -> dict:
    """Shared wrapper body: resolve date, run with retries, record.

    Returns the task's result dict. On exhaustion the failure is
    recorded first and the original exception re-raised, so Airflow
    marks the task failed while the history still shows what happened.
    """
    resolved = resolve_logical_date(logical_date, context)
    store = SqliteStore(db_path)
    try:
        if run_id is None:
            run_id = begin_task_path_run(store, resolved)
        outcome = execute_task_with_retries(task_fn, retries=retries)
        outcome.name = task_name
        record_task_outcome(store, run_id, outcome)
    finally:
        store.close()
    if outcome.status != "success":
        raise _task_error(outcome)
    return outcome.result


def _task_error(outcome: TaskOutcome) -> Exception:
    """Rebuild an exception from a failed outcome's recorded error."""
    message = outcome.error or f"{outcome.name} failed"
    kind, _, rest = message.partition(": ")
    cls = {"FileNotFoundError": FileNotFoundError,
           "RuntimeError": RuntimeError,
           "ValueError": ValueError}.get(kind, RuntimeError)
    return cls(rest or message)


def recorded_ingest_task(db_path, data_dir, files=DEFAULT_FILES,
                         logical_date=None, retries: int = 2,
                         run_id: int | None = None, **context) -> dict:
    """Airflow-wired ingest task: ingest, record the outcome, return it."""
    return _recorded("ingest",
                     lambda: ingest_task(db_path, data_dir, files=files),
                     db_path, logical_date=logical_date, retries=retries,
                     run_id=run_id, **context)


def recorded_transform_task(db_path, duckdb_path=None, data_dir=None,
                            logical_date=None, retries: int = 2,
                            run_id: int | None = None, **context) -> dict:
    """Airflow-wired transform task: transform, record the outcome, return it."""
    return _recorded("transform",
                     lambda: transform_task(db_path, duckdb_path=duckdb_path,
                                            data_dir=data_dir),
                     db_path, logical_date=logical_date, retries=retries,
                     run_id=run_id, **context)


def recorded_report_task(db_path, today=None, logical_date=None,
                         retries: int = 2, run_id: int | None = None,
                         **context) -> dict:
    """Airflow-wired report task: report, record the outcome, return it."""
    return _recorded("report",
                     lambda: report_task(db_path, today=today),
                     db_path, logical_date=logical_date, retries=retries,
                     run_id=run_id, **context)


def run_task_path(db_path, data_dir, logical_date: date | None = None,
                  retries: int = 2, today: date | None = None,
                  transform_data_dir=None) -> PipelineResult:
    """Drive the three recorded tasks in DAG order — the local Airflow simulation.

    Each task is invoked through its recorded wrapper (a separate call,
    as Airflow would invoke it), and each outcome lands in the shared
    task-path run row as it completes. A failing task aborts the path:
    downstream tasks are recorded as ``skipped`` and are not executed,
    exactly like ``run_daily``. Returns the assembled
    :class:`PipelineResult` with ``run_id`` set. ``transform_data_dir``
    overrides the transform's raw source (tests use it to inject a
    deliberately bad seed); production callers leave it ``None``.
    """
    logical_date = logical_date or date.today()
    duckdb_path = str(Path(db_path).with_suffix(".duckdb"))
    store = SqliteStore(db_path)
    try:
        run_id = begin_task_path_run(store, logical_date)
    finally:
        store.close()
    plan = [
        ("ingest", lambda: recorded_ingest_task(
            db_path, data_dir, logical_date=logical_date, retries=retries,
            run_id=run_id)),
        ("transform", lambda: recorded_transform_task(
            db_path, duckdb_path=duckdb_path, data_dir=transform_data_dir,
            logical_date=logical_date, retries=retries, run_id=run_id)),
        ("report", lambda: recorded_report_task(
            db_path, today=today or logical_date, logical_date=logical_date,
            retries=retries, run_id=run_id)),
    ]
    result = PipelineResult(logical_date=logical_date, run_id=run_id)
    blocked = False
    for name, fn in plan:
        if blocked:
            # Airflow would never start a downstream task after a
            # failure; record it as skipped for parity with run_daily.
            outcome = TaskOutcome(name=name, status="skipped", attempts=0)
            store = SqliteStore(db_path)
            try:
                record_task_outcome(store, run_id, outcome)
            finally:
                store.close()
            result.outcomes.append(outcome)
            continue
        try:
            fn()
        except Exception:
            # The wrapper already recorded the failed outcome (with
            # its real attempt count) before re-raising; the failure
            # blocks the rest of the path.
            blocked = True
            continue
        result.outcomes.append(TaskOutcome(name=name, status="success",
                                           attempts=0))
    # Re-read the stored row so the returned result carries the real
    # attempt counts and matches the durable history exactly; the
    # in-memory outcomes above are only the fallback if the row is
    # somehow missing (it cannot be: the wrappers created it).
    store = SqliteStore(db_path)
    try:
        stored = store.get_pipeline_run(run_id)
        if stored is not None:
            result = PipelineResult.from_dict(stored.result_dict)
            result.run_id = run_id
    finally:
        store.close()
    return result
