"""M15 — outcome status on the replay listing.

M14 recorded each replay's outcome, but the listing
(``GET /dead-letter-replays`` and the ``dead-letter-replays`` CLI)
returned replays without it: an operator listing replays had to call
``/replay-outcomes`` (or one single-replay call per replay) to learn
which were pending, applied, duplicated, or dead-lettered again.
M15 attaches each replay's latest outcome for its own group — or
``"pending"`` when no outcome row exists yet — to every replay
response, in one store query for the whole listing, and adds an
``?outcome=`` / ``--outcome`` filter so one call answers the queue.

No schema change: the outcome rows already exist (M14, schema v6).
The status is derived at read time from
``dead_letter_replay_outcomes``; a replay's status is decided only
by its own group's outcome, never by another group's row.
"""
import json
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient

from api.app import create_app
from pharmaflow import SqliteStore
from pharmaflow.__main__ import main as cli_main
from pharmaflow.streaming import (
    EventProducer,
    FileLogBroker,
    ReplayOutcome,
    StockReceived,
    consume_once,
    replay_dead_letter,
)

ROOT = Path(__file__).resolve().parents[1]
GROUP = "reconciliation-v1"
OTHER_GROUP = "alerts-v1"


def _seed_stock_plus_poison_sale(producer: EventProducer) -> None:
    """One valid stock receipt + one poison sale (quantity -2), both
    keyed to MED-001 so publish order is consume order."""
    producer.publish(StockReceived(event_id="evt-1", sku="MED-001",
                                   product_name="Paracetamol 500mg 100 tabs",
                                   quantity=100, reorder_point=20, unit_cost=4.50))
    producer.publish_raw(
        {"event_type": "SaleRecorded", "event_id": "evt-poison-1",
         "sale_id": "S-9", "sku": "MED-001", "quantity_sold": -2,
         "unit_price": 6.00},
        key="MED-001")


def _dead_lettered_db(log_dir: Path, db: Path) -> int:
    """Seed + consume so dead letter #1 (evt-poison-1) is recorded;
    return its record id."""
    _seed_stock_plus_poison_sale(EventProducer(FileLogBroker(log_dir)))
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1 and result.dlq == 1
    assert result.dead_letter_ids == [1]
    return 1


def test_latest_outcomes_empty_input(tmp_path):
    db = tmp_path / "pharma.db"
    with SqliteStore(db) as store:
        assert store.latest_outcomes_for_replays([]) == {}


def test_pending_replay_maps_to_none(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        replays = store.list_dead_letter_replays()
        assert len(replays) == 1
        statuses = store.latest_outcomes_for_replays(replays)
        assert statuses == {1: None}
        # The same lookup on a fresh store instance agrees.
    with SqliteStore(db) as store:
        assert store.latest_outcomes_for_replays(
            store.list_dead_letter_replays()) == {1: None}


def test_applied_status_after_consume(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1
    with SqliteStore(db) as store:
        statuses = store.latest_outcomes_for_replays(
            store.list_dead_letter_replays())
        assert set(statuses) == {1}
        outcome = statuses[1]
        assert outcome is not None
        assert outcome.outcome == "applied"
        assert outcome.replay_id == 1 and outcome.group == GROUP
        assert outcome.new_dead_letter_id is None
        assert outcome.consumption_run_id == 2


def test_double_replay_statuses(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1 and result.duplicates == 1
    with SqliteStore(db) as store:
        statuses = store.latest_outcomes_for_replays(
            store.list_dead_letter_replays())
        assert statuses[1] is not None and statuses[1].outcome == "applied"
        assert statuses[2] is not None and statuses[2].outcome == "duplicate"
        assert statuses[2].consumption_run_id == 2


def test_dead_lettered_again_status(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    producer = EventProducer(FileLogBroker(log_dir))
    producer.publish_raw(
        {"event_type": "SaleRecorded", "event_id": "evt-unknown-sku",
         "sale_id": "S-7", "sku": "MED-009", "quantity_sold": 7,
         "unit_price": 3.00},
        key="MED-009")
    result = consume_once(log_dir, db, group=GROUP)
    assert result.dlq == 1 and result.dead_letter_ids == [1]
    replay_dead_letter(log_dir, db, 1)
    result = consume_once(log_dir, db, group=GROUP)
    assert result.dlq == 1 and result.dead_letter_ids == [2]
    with SqliteStore(db) as store:
        statuses = store.latest_outcomes_for_replays(
            store.list_dead_letter_replays())
        outcome = statuses[1]
        assert outcome is not None
        assert outcome.outcome == "dead_lettered"
        assert outcome.new_dead_letter_id == 2


def test_other_group_outcome_does_not_leak(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        # A row recorded for another group (only possible by hand —
        # consume_once records only the replay's own group) must not
        # decide this replay's status.
        store.record_replay_outcome(ReplayOutcome(
            replay_id=1, dead_letter_id=1, group=OTHER_GROUP,
            event_id="evt-poison-1", outcome="applied",
            new_dead_letter_id=None, consumption_run_id=1))
        statuses = store.latest_outcomes_for_replays(
            store.list_dead_letter_replays())
        assert statuses == {1: None}
    # The replay's own group consuming now decides it, normally.
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1
    with SqliteStore(db) as store:
        statuses = store.latest_outcomes_for_replays(
            store.list_dead_letter_replays())
        assert statuses[1] is not None
        assert statuses[1].outcome == "applied"
        assert statuses[1].group == GROUP


def test_api_listing_status_pending_then_applied(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=db, stream_log_dir=log_dir))
    assert client.get("/dead-letter-replays").json() == []
    _dead_lettered_db(log_dir, db)
    resp = client.post("/dead-letters/1/replay",
                       json={"corrections": {"quantity_sold": 5}})
    assert resp.status_code == 201
    # A fresh replay is pending everywhere it is served.
    assert resp.json()["outcome"] == "pending"
    rows = client.get("/dead-letter-replays").json()
    assert len(rows) == 1 and rows[0]["outcome"] == "pending"
    latest = client.get("/dead-letter-replays/latest").json()
    assert latest["outcome"] == "pending"
    single = client.get("/dead-letter-replays/1").json()
    assert single["outcome"] == "pending" and single["outcomes"] == []
    # The next consume applies it; the listing flips in place.
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1
    rows = client.get("/dead-letter-replays").json()
    assert len(rows) == 1 and rows[0]["outcome"] == "applied"
    assert client.get("/dead-letter-replays/latest").json()["outcome"] == "applied"
    single = client.get("/dead-letter-replays/1").json()
    assert single["outcome"] == "applied"
    assert len(single["outcomes"]) == 1
    assert single["outcomes"][0]["outcome"] == "applied"
    # A second app instance on the same DB serves the same status.
    client2 = TestClient(create_app(db_path=db, stream_log_dir=log_dir))
    assert client2.get("/dead-letter-replays").json()[0]["outcome"] == "applied"


def test_api_listing_outcome_filter(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=db, stream_log_dir=log_dir))
    _dead_lettered_db(log_dir, db)
    client.post("/dead-letters/1/replay",
                json={"corrections": {"quantity_sold": 5}})
    consume_once(log_dir, db, group=GROUP)  # replay #1 applied
    client.post("/dead-letters/1/replay",
                json={"corrections": {"quantity_sold": 5}})  # replay #2 pending
    rows = client.get("/dead-letter-replays").json()
    assert [(r["replay_id"], r["outcome"]) for r in rows] == [
        (2, "pending"), (1, "applied")]
    applied = client.get("/dead-letter-replays",
                         params={"outcome": "applied"}).json()
    assert [(r["replay_id"], r["outcome"]) for r in applied] == [(1, "applied")]
    pending = client.get("/dead-letter-replays",
                         params={"outcome": "pending"}).json()
    assert [(r["replay_id"], r["outcome"]) for r in pending] == [(2, "pending")]
    assert client.get("/dead-letter-replays",
                      params={"outcome": "duplicate"}).json() == []
    assert client.get("/dead-letter-replays",
                      params={"outcome": "dead_lettered"}).json() == []
    bad = client.get("/dead-letter-replays", params={"outcome": "nope"})
    assert bad.status_code == 422
    assert "pending / applied" in bad.json()["detail"]


def test_cli_listing_shows_outcome(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    assert cli_main(["dead-letter-replay", "--db", str(db),
                     "--log-dir", str(log_dir), "--id", "1",
                     "--corrections", '{"quantity_sold": 5}']) == 0
    assert cli_main(["dead-letter-replays", "--db", str(db)]) == 0
    assert "outcome=pending" in capsys.readouterr().out
    assert cli_main(["dead-letter-replays", "--db", str(db), "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert len(rows) == 1 and rows[0]["outcome"] == "pending"
    assert rows[0]["replay_id"] == 1
    assert cli_main(["dead-letter-replays", "--db", str(db),
                     "--latest", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["outcome"] == "pending"
    consume_once(log_dir, db, group=GROUP)
    assert cli_main(["dead-letter-replays", "--db", str(db)]) == 0
    assert "outcome=applied" in capsys.readouterr().out
    assert cli_main(["dead-letter-replays", "--db", str(db), "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert rows[0]["outcome"] == "applied"


def test_cli_outcome_filter(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    cli_main(["dead-letter-replay", "--db", str(db),
              "--log-dir", str(log_dir), "--id", "1",
              "--corrections", '{"quantity_sold": 5}'])
    consume_once(log_dir, db, group=GROUP)  # replay #1 applied
    cli_main(["dead-letter-replay", "--db", str(db),
              "--log-dir", str(log_dir), "--id", "1",
              "--corrections", '{"quantity_sold": 5}'])  # replay #2 pending
    capsys.readouterr()  # drain the replay prints before parsing JSON
    assert cli_main(["dead-letter-replays", "--db", str(db),
                     "--outcome", "applied", "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert [(r["replay_id"], r["outcome"]) for r in rows] == [(1, "applied")]
    assert cli_main(["dead-letter-replays", "--db", str(db),
                     "--outcome", "pending", "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert [(r["replay_id"], r["outcome"]) for r in rows] == [(2, "pending")]
    assert cli_main(["dead-letter-replays", "--db", str(db),
                     "--outcome", "duplicate"]) == 0
    assert "No dead-letter replays recorded." in capsys.readouterr().out
    # An unknown status is rejected by argparse (exit 2).
    with pytest.raises(SystemExit) as exc:
        cli_main(["dead-letter-replays", "--db", str(db),
                  "--outcome", "nope"])
    assert exc.value.code == 2
