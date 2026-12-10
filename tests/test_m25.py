"""M25 — task-path pipeline-run recording.

Under Airflow the DAG's three tasks run as separate ``PythonOperator``
executions, so no single ``run_daily`` call ever happened and the M9
run history never saw Airflow-executed runs. M25 adds the shared
recorder: each Airflow-wired wrapper records its outcome into one
task-path run row per logical date (``"source": "task-path"`` in the
stored payload; no schema change, still version 6), and
``run_task_path`` drives the same three wrappers in DAG order as the
local simulation of the Airflow path. The DAG file itself is wiring
only and is not claimed as executed — the callables it wires are,
here.
"""
import importlib.util
import json
from datetime import date, datetime
from pathlib import Path

import pytest

pytest.importorskip("duckdb")
pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient

from api.app import create_app
from pharmaflow import SqliteStore
from pharmaflow.__main__ import main as cli_main
from pharmaflow.observability import render_pipeline_prometheus
from pharmaflow.orchestration import (
    PipelineResult,
    TaskOutcome,
    execute_task_with_retries,
    run_daily,
)
from pharmaflow.task_run import (
    begin_task_path_run,
    record_task_outcome,
    recorded_ingest_task,
    recorded_report_task,
    recorded_transform_task,
    resolve_logical_date,
    run_task_path,
)

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "sample_data"
REF = date(2026, 10, 22)


# --- shared retry loop ------------------------------------------------------

def test_execute_task_with_retries_success_first_try():
    calls = []
    outcome = execute_task_with_retries(lambda: calls.append(1) or {"ok": True})
    assert outcome.status == "success" and outcome.attempts == 1
    assert outcome.result == {"ok": True} and outcome.error is None
    assert calls == [1]


def test_execute_task_with_retries_flaky_then_success():
    state = {"n": 0}

    def flaky():
        state["n"] += 1
        if state["n"] == 1:
            raise ValueError("boom")
        return {"done": True}

    outcome = execute_task_with_retries(flaky, retries=2)
    assert outcome.status == "success" and outcome.attempts == 2
    assert outcome.result == {"done": True} and outcome.error is None


def test_execute_task_with_retries_exhaustion():
    outcome = execute_task_with_retries(
        lambda: (_ for _ in ()).throw(ValueError("boom")), retries=1)
    assert outcome.status == "failed" and outcome.attempts == 2
    assert outcome.error == "ValueError: boom" and outcome.result is None


# --- logical-date resolution -------------------------------------------------

def test_resolve_logical_date_explicit_wins_over_context():
    assert resolve_logical_date(REF, {"ds": "2026-12-25"}) == REF
    assert resolve_logical_date(datetime(2026, 12, 4, 9, 30)) == date(2026, 12, 4)


def test_resolve_logical_date_from_airflow_context():
    assert resolve_logical_date(None, {"ds": "2026-12-04"}) == date(2026, 12, 4)
    assert resolve_logical_date(
        None, {"logical_date": datetime(2026, 12, 4, 0, 0)}) == date(2026, 12, 4)
    assert isinstance(resolve_logical_date(None, {}), date)


# --- store-level recorder ----------------------------------------------------

def test_begin_task_path_run_creates_and_reuses_row(tmp_path):
    db = tmp_path / "pharma.db"
    with SqliteStore(db) as store:
        assert store.schema_version == 6  # no schema change in M25
        first = begin_task_path_run(store, REF)
        second = begin_task_path_run(store, REF)
        assert first == second
        assert store.count_pipeline_runs() == 1
        run = store.get_pipeline_run(first)
        assert run.result_dict["source"] == "task-path"
        assert run.result_dict["outcomes"] == []
        # A run with no task outcomes has not succeeded.
        assert run.succeeded is False and run.failed_task is None
        assert store.find_task_path_run_id(REF) == first
        assert store.find_task_path_run_id(date(2026, 10, 23)) is None
        assert store.get_pipeline_run(999) is None


def test_record_task_outcome_append_replace_and_recompute(tmp_path):
    db = tmp_path / "pharma.db"
    with SqliteStore(db) as store:
        run_id = begin_task_path_run(store, REF)
        record_task_outcome(store, run_id, TaskOutcome(
            name="ingest", status="success", attempts=1, result={"x": 1}))
        record_task_outcome(store, run_id, TaskOutcome(
            name="transform", status="failed", attempts=3, error="boom"))
        run = store.get_pipeline_run(run_id)
        assert run.succeeded is False and run.failed_task == "transform"
        assert [o["name"] for o in run.result_dict["outcomes"]] == ["ingest", "transform"]
        # A retried task's latest outcome replaces its earlier one.
        record_task_outcome(store, run_id, TaskOutcome(
            name="ingest", status="failed", attempts=2, error="ValueError: late"))
        run = store.get_pipeline_run(run_id)
        assert len(run.result_dict["outcomes"]) == 2
        by_name = {o["name"]: o for o in run.result_dict["outcomes"]}
        assert by_name["ingest"]["attempts"] == 2  # latest attempt replaced in place
        assert [o["name"] for o in run.result_dict["outcomes"]] == ["ingest", "transform"]
        assert run.failed_task == "ingest"
        with pytest.raises(KeyError):
            record_task_outcome(store, 999, TaskOutcome(
                name="ingest", status="success", attempts=1))


# --- recorded wrappers -------------------------------------------------------

def test_recorded_ingest_task_records_outcome_and_returns_result(tmp_path):
    db = tmp_path / "pharma.db"
    result = recorded_ingest_task(db, DATA_DIR, logical_date=REF)
    assert result["inventory_skus"] == 5 and result["sales_records"] == 3
    with SqliteStore(db) as store:
        assert store.count_pipeline_runs() == 1
        run = store.latest_pipeline_run()
        assert run.result_dict["source"] == "task-path"
        assert len(run.result_dict["outcomes"]) == 1
        outcome = run.result_dict["outcomes"][0]
        assert outcome["name"] == "ingest" and outcome["status"] == "success"
        assert outcome["attempts"] == 1


def test_recorded_task_failure_records_then_raises(tmp_path):
    db = tmp_path / "pharma.db"
    missing = tmp_path / "no_such_dir"
    with pytest.raises(FileNotFoundError, match="input file not found"):
        recorded_ingest_task(db, missing, logical_date=REF, retries=1)
    with SqliteStore(db) as store:
        run = store.latest_pipeline_run()
        assert run.succeeded is False and run.failed_task == "ingest"
        outcome = run.result_dict["outcomes"][0]
        assert outcome["status"] == "failed" and outcome["attempts"] == 2
        assert outcome["error"].startswith("FileNotFoundError:")


def test_recorded_tasks_resolve_date_from_airflow_context(tmp_path):
    db = tmp_path / "pharma.db"
    recorded_ingest_task(db, DATA_DIR, ds="2026-12-04")
    recorded_transform_task(db, logical_date=datetime(2026, 12, 4, 6, 0))
    with SqliteStore(db) as store:
        assert store.count_pipeline_runs() == 1  # same dag run, one row
        run = store.latest_pipeline_run()
        assert run.logical_date == date(2026, 12, 4)
        assert [o["name"] for o in run.result_dict["outcomes"]] == [
            "ingest", "transform"]


# --- run_task_path: the local Airflow simulation ------------------------------

def test_run_task_path_success(tmp_path):
    db = tmp_path / "pharma.db"
    result = run_task_path(db, DATA_DIR, logical_date=REF, today=REF)
    assert result.succeeded and result.run_id == 1
    assert [o.name for o in result.outcomes] == ["ingest", "transform", "report"]
    assert all(o.status == "success" for o in result.outcomes)
    assert result.outcomes[0].result["inventory_skus"] == 5
    with SqliteStore(db) as store:
        assert store.count_pipeline_runs() == 1
        run = store.latest_pipeline_run()
        assert run.result_dict["source"] == "task-path"
        assert run.succeeded is True
        assert len(store.inventory) == 5 and len(store.sales) == 3


def test_run_task_path_failure_aborts_with_skipped(tmp_path):
    db = tmp_path / "pharma.db"
    result = run_task_path(db, tmp_path / "missing", logical_date=REF, today=REF)
    assert not result.succeeded and result.failed_task == "ingest"
    assert [(o.name, o.status) for o in result.outcomes] == [
        ("ingest", "failed"), ("transform", "skipped"), ("report", "skipped")]
    assert result.outcomes[1].attempts == 0
    with SqliteStore(db) as store:
        # The failed run is still recorded: history, not just green runs.
        assert store.count_pipeline_runs() == 1
        run = store.latest_pipeline_run()
        assert run.succeeded is False and run.failed_task == "ingest"


def test_run_task_path_rerun_same_date_reuses_row(tmp_path):
    db = tmp_path / "pharma.db"
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    first = run_task_path(db, DATA_DIR, logical_date=REF, retries=1, today=REF,
                          transform_data_dir=empty_dir)
    assert not first.succeeded and first.failed_task == "transform"
    second = run_task_path(db, DATA_DIR, logical_date=REF, retries=1, today=REF)
    assert second.succeeded, [(o.name, o.error) for o in second.outcomes]
    assert second.run_id == first.run_id  # one row per logical date
    # Ingest on the re-run is a recognised duplicate, not new data.
    assert all(i["already_imported"]
               for i in second.outcomes[0].result["imports"])
    with SqliteStore(db) as store:
        assert store.count_pipeline_runs() == 1
        assert len(store.inventory) == 5 and len(store.sales) == 3


def test_run_daily_and_task_path_coexist(tmp_path):
    db = tmp_path / "pharma.db"
    task_path = run_task_path(db, DATA_DIR, logical_date=REF, today=REF)
    daily = run_daily(db, DATA_DIR, logical_date=REF, retries=2, today=REF)
    assert task_path.run_id != daily.run_id
    with SqliteStore(db) as store:
        assert store.count_pipeline_runs() == 2
        assert store.find_task_path_run_id(REF) == task_path.run_id
        latest = store.latest_pipeline_run()
        assert latest.run_id == daily.run_id
        assert "source" not in latest.result_dict  # M9 rows carry no marker


# --- CLI ----------------------------------------------------------------------

def test_cli_run_task_path(tmp_path, capsys):
    db = tmp_path / "pharma.db"
    rc = cli_main(["run-task-path", "--db", str(db), "--data-dir", str(DATA_DIR),
                   "--date", "2026-10-22"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "Pipeline succeeded: True" in out
    assert "Recorded as task-path pipeline run #1" in out
    rc = cli_main(["pipeline-runs", "--db", str(db)])
    assert rc == 0
    assert "source=task-path" in capsys.readouterr().out
    rc = cli_main(["pipeline-runs", "--db", str(db), "--json"])
    assert rc == 0
    runs = json.loads(capsys.readouterr().out)
    assert runs[0]["result"]["source"] == "task-path"
    # A failed task path exits non-zero, like run-daily.
    rc = cli_main(["run-task-path", "--db", str(tmp_path / "other.db"),
                   "--data-dir", str(tmp_path / "missing"),
                   "--date", "2026-10-22"])
    assert rc == 1


# --- API + metrics -------------------------------------------------------------

def test_api_task_path_run(tmp_path):
    db = tmp_path / "api.db"
    run_task_path(db, DATA_DIR, logical_date=REF, today=REF)
    with TestClient(create_app(db)) as client:
        latest = client.get("/pipeline-runs/latest").json()
        assert latest["source"] == "task-path"
        assert latest["succeeded"] is True
        metrics = client.get("/metrics").text
        assert 'pharmaflow_pipeline_succeeded{logical_date="2026-10-22",source="task-path"} 1' in metrics
        assert "pharmaflow_pipeline_runs_total 1" in metrics
        assert client.get("/openapi.json").json()["info"]["version"] == "0.21.0"


def test_render_pipeline_prometheus_source_label_optional():
    result = PipelineResult(logical_date=REF, outcomes=[
        TaskOutcome(name="ingest", status="success", attempts=1)])
    labelled = render_pipeline_prometheus(result, logical_date=REF, source="task-path")
    assert 'pharmaflow_pipeline_succeeded{logical_date="2026-10-22",source="task-path"} 1' in labelled
    # Without a source the output is exactly the M9 form.
    plain = render_pipeline_prometheus(result, logical_date=REF)
    assert 'pharmaflow_pipeline_succeeded{logical_date="2026-10-22"} 1' in plain
    assert "source" not in plain


# --- DAG wiring -----------------------------------------------------------------

def test_dag_module_imports_without_airflow_and_wires_recorded_tasks():
    spec = importlib.util.spec_from_file_location(
        "pharmaflow_daily", ROOT / "airflow" / "dags" / "pharmaflow_daily.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.DAG is None  # no Airflow installed here; wiring only
    assert module.recorded_ingest_task is recorded_ingest_task
    assert module.recorded_transform_task is recorded_transform_task
    assert module.recorded_report_task is recorded_report_task
    # The recorded wrappers are the DAG's task callables, not the bare ones.
    from pharmaflow.orchestration import ingest_task
    assert module.recorded_ingest_task is not ingest_task
