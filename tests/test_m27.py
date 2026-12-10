"""M27 — pipeline-run retention.

The ``pipeline_runs`` table grows without bound: every completed run
appends (M9), including same-date re-runs and both recording paths
(M25). M27 adds a retention policy — ``prune_pipeline_runs`` keeps
the newest ``keep_per_source`` rows of each source (``"run-daily"``
for M9 rows, which carry no marker, and ``"task-path"`` for M25
rows) and deletes the rest — exposed through a ``pipeline-runs-prune``
CLI command (with ``--dry-run``) and ``POST /pipeline-runs/prune``.
The latest run of every source is kept by construction, so a prune
can never remove the run ``/pipeline-runs/latest`` serves or the
gauges on ``/metrics`` are labelled with. No schema change, still
version 6.
"""
import json
from datetime import date
from pathlib import Path

import pytest

pytest.importorskip("duckdb")
pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient

from api.app import create_app
from pharmaflow import SqliteStore
from pharmaflow.__main__ import main as cli_main
from pharmaflow.orchestration import run_daily
from pharmaflow.task_run import run_task_path

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "sample_data"
REF = date(2026, 10, 22)


def _run_dict(logical_date, source=None):
    """A minimal completed-run payload, as ``PipelineResult.to_dict`` builds."""
    payload = {
        "logical_date": logical_date.isoformat(),
        "outcomes": [
            {"name": "ingest", "status": "success", "attempts": 1,
             "result": {}, "error": None},
            {"name": "transform", "status": "success", "attempts": 1,
             "result": {}, "error": None},
            {"name": "report", "status": "success", "attempts": 1,
             "result": {}, "error": None},
        ],
    }
    if source is not None:
        payload["source"] = source
    return payload


def _record_n(store, n, source=None):
    return [store.record_pipeline_run(_run_dict(REF, source)) for _ in range(n)]


# --- store ------------------------------------------------------------------

def test_prune_empty_store(tmp_path):
    store = SqliteStore(str(tmp_path / "p.db"))
    try:
        report = store.prune_pipeline_runs()
        assert report == {"keep_per_source": 10, "dry_run": False,
                          "pruned": 0, "kept": 0, "per_source": {}}
        assert store.count_pipeline_runs() == 0
    finally:
        store.close()


def test_prune_run_daily_only_keeps_newest(tmp_path):
    store = SqliteStore(str(tmp_path / "p.db"))
    try:
        ids = _record_n(store, 5)
        report = store.prune_pipeline_runs(keep_per_source=2)
        assert report["pruned"] == 3 and report["kept"] == 2
        assert report["per_source"] == {
            "run-daily": {"kept": 2, "pruned": 3,
                          "pruned_ids": ids[:3][::-1]}}
        assert store.count_pipeline_runs() == 2
        assert [r.run_id for r in store.list_pipeline_runs()] == ids[3:][::-1]
        assert store.latest_pipeline_run().run_id == ids[4]
    finally:
        store.close()


def test_prune_keeps_latest_per_source(tmp_path):
    store = SqliteStore(str(tmp_path / "p.db"))
    try:
        daily = _record_n(store, 3)                      # ids 1-3
        task = _record_n(store, 2, source="task-path")   # ids 4-5
        report = store.prune_pipeline_runs(keep_per_source=1)
        assert report["pruned"] == 3 and report["kept"] == 2
        assert report["per_source"]["run-daily"] == {
            "kept": 1, "pruned": 2, "pruned_ids": daily[:2][::-1]}
        assert report["per_source"]["task-path"] == {
            "kept": 1, "pruned": 1, "pruned_ids": task[:1]}
        assert [r.run_id for r in store.list_pipeline_runs()] == [5, 3]
        assert store.latest_pipeline_run().run_id == 5
    finally:
        store.close()


def test_prune_dry_run_deletes_nothing(tmp_path):
    store = SqliteStore(str(tmp_path / "p.db"))
    try:
        ids = _record_n(store, 5)
        report = store.prune_pipeline_runs(keep_per_source=2, dry_run=True)
        assert report["dry_run"] is True
        assert report["pruned"] == 3 and report["kept"] == 2
        assert report["per_source"]["run-daily"]["pruned_ids"] == ids[:3][::-1]
        assert store.count_pipeline_runs() == 5
        assert [r.run_id for r in store.list_pipeline_runs()] == ids[::-1]
        # The same dry run twice reports identically: nothing moved.
        assert store.prune_pipeline_runs(
            keep_per_source=2, dry_run=True) == report
    finally:
        store.close()


def test_prune_keep_validation(tmp_path):
    store = SqliteStore(str(tmp_path / "p.db"))
    try:
        _record_n(store, 3)
        for bad in (0, -1, "10", 2.5, True):
            with pytest.raises(ValueError):
                store.prune_pipeline_runs(keep_per_source=bad)
        assert store.count_pipeline_runs() == 3
        # Above 100 clamps to 100 (the M23/M24 limit rule).
        report = store.prune_pipeline_runs(keep_per_source=500)
        assert report["keep_per_source"] == 100
        assert report["pruned"] == 0 and report["kept"] == 3
    finally:
        store.close()


def test_prune_real_runs_both_paths(tmp_path):
    db = str(tmp_path / "p.db")
    run_daily(db, str(DATA_DIR), logical_date=REF, today=REF)
    run_daily(db, str(DATA_DIR), logical_date=REF, today=REF)
    run_task_path(db, str(DATA_DIR), logical_date=REF, today=REF)
    store = SqliteStore(db)
    try:
        assert store.count_pipeline_runs() == 3
        report = store.prune_pipeline_runs(keep_per_source=1)
        assert report["pruned"] == 1 and report["kept"] == 2
        assert report["per_source"]["run-daily"]["pruned"] == 1
        assert report["per_source"]["task-path"]["pruned"] == 0
        remaining = store.list_pipeline_runs()
        assert [r.result_dict.get("source", "run-daily") for r in remaining] == [
            "task-path", "run-daily"]
        assert store.latest_pipeline_run().result_dict["source"] == "task-path"
        # Recording still works after a prune; ids keep increasing.
        new_id = store.record_pipeline_run(_run_dict(REF))
        assert new_id == 4 and store.count_pipeline_runs() == 3
    finally:
        store.close()


# --- API --------------------------------------------------------------------

def test_api_prune(tmp_path):
    db = str(tmp_path / "p.db")
    run_daily(db, str(DATA_DIR), logical_date=REF, today=REF)
    run_daily(db, str(DATA_DIR), logical_date=REF, today=REF)
    run_task_path(db, str(DATA_DIR), logical_date=REF, today=REF)
    client = TestClient(create_app(db))
    report = client.post("/pipeline-runs/prune",
                         json={"keep_per_source": 1}).json()
    assert report["pruned"] == 1 and report["kept"] == 2
    assert report["per_source"]["run-daily"]["pruned"] == 1
    runs = client.get("/pipeline-runs").json()
    assert [r["run_id"] for r in runs] == [3, 2]
    assert [r["source"] for r in runs] == ["task-path", "run-daily"]
    latest = client.get("/pipeline-runs/latest").json()
    assert latest["run_id"] == 3 and latest["source"] == "task-path"
    metrics = client.get("/metrics").text
    assert "pharmaflow_pipeline_runs_total 2" in metrics
    assert 'source="task-path"' in metrics
    # A second app instance on the same DB sees the pruned history.
    client2 = TestClient(create_app(db))
    assert [r["run_id"] for r in client2.get("/pipeline-runs").json()] == [3, 2]


def test_api_prune_validation(tmp_path):
    db = str(tmp_path / "p.db")
    run_daily(db, str(DATA_DIR), logical_date=REF, today=REF)
    client = TestClient(create_app(db))
    for bad in ({"keep_per_source": 0}, {"keep_per_source": "ten"},
                {"keep_per_source": 2.5}, {"dry_run": "yes"}):
        assert client.post("/pipeline-runs/prune", json=bad).status_code == 422
    assert len(client.get("/pipeline-runs").json()) == 1
    # Empty body defaults to keep 10 and deletes nothing here.
    report = client.post("/pipeline-runs/prune", json={}).json()
    assert report["pruned"] == 0 and report["kept"] == 1
    dry = client.post("/pipeline-runs/prune",
                      json={"keep_per_source": 1, "dry_run": True}).json()
    assert dry["dry_run"] is True and dry["pruned"] == 0


# --- CLI --------------------------------------------------------------------

def test_cli_prune(tmp_path, capsys):
    db = str(tmp_path / "p.db")
    run_daily(db, str(DATA_DIR), logical_date=REF, today=REF)
    run_daily(db, str(DATA_DIR), logical_date=REF, today=REF)
    run_task_path(db, str(DATA_DIR), logical_date=REF, today=REF)
    assert cli_main(["pipeline-runs-prune", "--db", db,
                     "--keep-per-source", "1", "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "Would prune 1 pipeline run(s)" in out
    assert "run-daily: kept 1, pruned 1 (#1)" in out
    assert "task-path: kept 1, pruned 0" in out
    store = SqliteStore(db)
    try:
        assert store.count_pipeline_runs() == 3  # dry run deleted nothing
    finally:
        store.close()
    assert cli_main(["pipeline-runs-prune", "--db", db,
                     "--keep-per-source", "1", "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["pruned"] == 1 and report["kept"] == 2
    assert report["per_source"]["run-daily"]["pruned_ids"] == [1]
    store = SqliteStore(db)
    try:
        assert store.count_pipeline_runs() == 2
        assert [r.run_id for r in store.list_pipeline_runs()] == [3, 2]
    finally:
        store.close()


def test_cli_prune_errors(tmp_path, capsys):
    missing = str(tmp_path / "nope.db")
    assert cli_main(["pipeline-runs-prune", "--db", missing]) == 2
    assert "database not found" in capsys.readouterr().out
    db = str(tmp_path / "p.db")
    run_daily(db, str(DATA_DIR), logical_date=REF, today=REF)
    assert cli_main(["pipeline-runs-prune", "--db", db,
                     "--keep-per-source", "0"]) == 2
    assert "positive integer" in capsys.readouterr().out
    store = SqliteStore(db)
    try:
        assert store.count_pipeline_runs() == 1
    finally:
        store.close()
