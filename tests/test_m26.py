"""M26 — transform re-run idempotence.

Before this milestone, re-running a completed pipeline over the same
warehouse file failed at transform in both paths (``run_daily`` and
the task path): the cleanup in ``run_transform`` issued a fixed
``DROP TABLE`` for every object, and DuckDB raises a catalog error
when ``DROP TABLE`` names a view (``stg_inventory`` / ``stg_sales``
are views; ``inventory_current`` is a table). The first run of a
date succeeded; the second recorded a transform failure and skipped
the report, even though nothing about the data had changed.

The fix drops each object by its catalogued kind (see
``pharmaflow.transform._drop_existing_objects``). These tests prove
the re-run completes with identical results, in both pipeline paths,
and that real transform failures still fail.
"""
from datetime import date
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")

from pharmaflow import SqliteStore, ingest_file
from pharmaflow.__main__ import main as cli_main
from pharmaflow.orchestration import run_daily
from pharmaflow.task_run import run_task_path
from pharmaflow.transform import run_transform

ROOT = Path(__file__).resolve().parents[1]
INV = ROOT / "sample_data" / "inventory.csv"
SALES = ROOT / "sample_data" / "sales.csv"
DATA_DIR = ROOT / "sample_data"
REF = date(2026, 10, 22)
EXPECTED_MODELS = {"stg_inventory": 5, "stg_sales": 3, "inventory_current": 5}


@pytest.fixture()
def loaded_db(tmp_path):
    db = tmp_path / "pharma.db"
    with SqliteStore(db) as s:
        ingest_file(INV, s)
        ingest_file(SALES, s)
    return db


# --- transform level ----------------------------------------------------------

def test_rerun_transform_same_warehouse_file_succeeds(loaded_db, tmp_path):
    # The exact M25 failure: a completed run leaves stg_* views behind.
    wh = tmp_path / "wh.duckdb"
    first = run_transform(db_path=loaded_db, duckdb_path=wh)
    assert first.model_row_counts == EXPECTED_MODELS and first.all_tests_passed
    second = run_transform(db_path=loaded_db, duckdb_path=wh)
    assert second.model_row_counts == EXPECTED_MODELS
    assert len(second.tests) == 8 and second.all_tests_passed
    # The rebuilt warehouse still holds the models, not leftovers.
    con = duckdb.connect(str(wh))
    try:
        kinds = dict(con.execute(
            "SELECT table_name, table_type FROM information_schema.tables "
            "WHERE table_schema = 'main'").fetchall())
        current_count = con.execute(
            "SELECT count(*) FROM inventory_current").fetchone()[0]
    finally:
        con.close()
    assert kinds["stg_inventory"] == "VIEW"
    assert kinds["inventory_current"] == "BASE TABLE"
    assert current_count == 5


def test_rerun_transform_csv_seed_same_warehouse_file(tmp_path):
    wh = tmp_path / "wh.duckdb"
    first = run_transform(data_dir=DATA_DIR, duckdb_path=wh)
    second = run_transform(data_dir=DATA_DIR, duckdb_path=wh)
    assert first.model_row_counts == second.model_row_counts == EXPECTED_MODELS
    assert second.all_tests_passed


def test_drop_handles_swapped_view_table_kinds(tmp_path):
    # A warehouse whose objects have the opposite kinds (stg as a
    # table, inventory_current as a view) must still rebuild: the
    # drop is driven by the catalog, not by assumed kinds.
    wh = tmp_path / "wh.duckdb"
    con = duckdb.connect(str(wh))
    con.execute("CREATE TABLE stg_inventory AS SELECT 1 AS sku")
    con.execute("CREATE VIEW inventory_current AS SELECT * FROM stg_inventory")
    con.close()
    result = run_transform(data_dir=DATA_DIR, duckdb_path=wh)
    assert result.model_row_counts == EXPECTED_MODELS and result.all_tests_passed


def test_rerun_after_failed_transform_succeeds(tmp_path):
    # A run that fails the schema tests leaves models + raw tables
    # behind; the next run with good data must still rebuild cleanly.
    bad = tmp_path / "bad_seed"
    bad.mkdir()
    inv_text = INV.read_text()
    (bad / "inventory.csv").write_text(inv_text + inv_text.splitlines()[1] + "\n")
    (bad / "sales.csv").write_text(SALES.read_text())
    wh = tmp_path / "wh.duckdb"
    failed = run_transform(data_dir=bad, duckdb_path=wh)
    assert not failed.all_tests_passed
    fixed = run_transform(data_dir=DATA_DIR, duckdb_path=wh)
    assert fixed.model_row_counts == EXPECTED_MODELS and fixed.all_tests_passed


def test_rerun_still_fails_on_bad_data(tmp_path):
    # The fix must not swallow real transform failures: bad data
    # fails on the first run and on the re-run alike.
    bad = tmp_path / "bad_seed"
    bad.mkdir()
    inv_text = INV.read_text()
    (bad / "inventory.csv").write_text(inv_text + inv_text.splitlines()[1] + "\n")
    (bad / "sales.csv").write_text(SALES.read_text())
    wh = tmp_path / "wh.duckdb"
    for _ in range(2):
        result = run_transform(data_dir=bad, duckdb_path=wh)
        failed = {t.name for t in result.tests if not t.passed}
        assert "unique_stg_inventory_sku" in failed


# --- pipeline level -----------------------------------------------------------

def test_run_daily_twice_same_date_succeeds(tmp_path):
    db = tmp_path / "pharma.db"
    first = run_daily(db, DATA_DIR, logical_date=REF, retries=2, today=REF)
    assert first.succeeded, [(o.name, o.error) for o in first.outcomes]
    second = run_daily(db, DATA_DIR, logical_date=REF, retries=2, today=REF)
    assert second.succeeded, [(o.name, o.error) for o in second.outcomes]
    assert all(o.attempts == 1 for o in second.outcomes)
    # Ingest on the re-run is a recognised duplicate, not new data.
    assert all(i["already_imported"]
               for i in second.outcomes[0].result["imports"])
    assert second.outcomes[1].result["models"] == EXPECTED_MODELS
    assert second.outcomes[2].result["total_inventory_value"] == pytest.approx(943.60)
    with SqliteStore(db) as s:
        assert len(s.inventory) == 5 and len(s.sales) == 3
        assert s.count_pipeline_runs() == 2
        assert s.latest_pipeline_run().succeeded is True


def test_run_task_path_twice_same_date_succeeds(tmp_path):
    db = tmp_path / "pharma.db"
    first = run_task_path(db, DATA_DIR, logical_date=REF, today=REF)
    assert first.succeeded, [(o.name, o.error) for o in first.outcomes]
    second = run_task_path(db, DATA_DIR, logical_date=REF, today=REF)
    assert second.succeeded, [(o.name, o.error) for o in second.outcomes]
    assert second.run_id == first.run_id  # one task-path row per logical date
    assert second.outcomes[1].result["models"] == EXPECTED_MODELS
    with SqliteStore(db) as s:
        assert len(s.inventory) == 5 and len(s.sales) == 3
        assert s.count_pipeline_runs() == 1
        assert s.latest_pipeline_run().succeeded is True


def test_cli_run_daily_twice_same_date(tmp_path, capsys):
    db = tmp_path / "pharma.db"
    for n in (1, 2):
        rc = cli_main(["run-daily", "--db", str(db), "--data-dir", str(DATA_DIR),
                       "--date", "2026-10-22"])
        assert rc == 0
        out = capsys.readouterr().out
        assert "Pipeline succeeded: True" in out
        assert f"Recorded as pipeline run #{n}" in out
