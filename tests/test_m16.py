"""M16 — replay status on the dead-letter listing.

M13/M15 made replays (and their outcomes) queryable, but the
dead-letter listing (``GET /dead-letters`` and the ``dead-letters``
CLI) still returned dead letters without saying whether each one
had been replayed: an operator listing dead letters had to call
``/dead-letter-replays`` (or one call per dead letter) to learn
which were still awaiting a fix. M16 attaches each dead letter's
latest replay for its own group — or ``"not_replayed"`` when no
replay row exists yet — to every dead-letter response, in one
store query for the whole listing, and adds a
``?replay_status=`` / ``--replay-status`` filter so one call
answers the queue.

No schema change: the replay rows already exist (M13, schema v6).
The status is derived at read time from ``dead_letter_replays``;
a dead letter's status is decided only by its own group's replay,
never by another group's row (the same scoping rule as M15).
``latest_replay_id`` is the newest replay's row id, so the
operator can follow the link to the replay listing (M15) for its
outcome without guessing which replay it was.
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


def _two_dead_lettered_db(log_dir: Path, db: Path) -> list[int]:
    """Seed + consume so dead letters #1 and #2 are recorded;
    return their record ids."""
    producer = EventProducer(FileLogBroker(log_dir))
    _seed_stock_plus_poison_sale(producer)
    producer.publish_raw(
        {"event_type": "SaleRecorded", "event_id": "evt-poison-2",
         "sale_id": "S-10", "sku": "MED-002", "quantity_sold": -3,
         "unit_price": 2.00},
        key="MED-002")
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1 and result.dlq == 2
    assert result.dead_letter_ids == [1, 2]
    return [1, 2]


def test_latest_replays_empty_input(tmp_path):
    db = tmp_path / "pharma.db"
    with SqliteStore(db) as store:
        assert store.latest_replays_for_dead_letters([]) == {}


def test_unreplayed_dead_letter_maps_to_none(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    with SqliteStore(db) as store:
        letters = store.list_dead_letters()
        assert len(letters) == 1
        statuses = store.latest_replays_for_dead_letters(letters)
        assert statuses == {1: None}
    # The same lookup on a fresh store instance agrees.
    with SqliteStore(db) as store:
        assert store.latest_replays_for_dead_letters(
            store.list_dead_letters()) == {1: None}


def test_replayed_maps_to_latest_replay(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        statuses = store.latest_replays_for_dead_letters(
            store.list_dead_letters())
        assert set(statuses) == {1}
        replay = statuses[1]
        assert replay is not None
        assert replay.replay_id == 1
        assert replay.dead_letter_id == 1 and replay.group == GROUP
        assert replay.event_id == "evt-poison-1"


def test_double_replay_maps_to_newer(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        statuses = store.latest_replays_for_dead_letters(
            store.list_dead_letters())
        replay = statuses[1]
        assert replay is not None
        assert replay.replay_id == 2
        assert replay.dead_letter_id == 1


def test_other_group_replay_does_not_leak(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    # A replay recorded for another group (the CLI --group override)
    # must not decide this dead letter's status.
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5},
                       group=OTHER_GROUP)
    with SqliteStore(db) as store:
        statuses = store.latest_replays_for_dead_letters(
            store.list_dead_letters())
        assert statuses == {1: None}
    # Replaying for the letter's own group now marks it replayed,
    # and the lookup returns that replay, not the other group's.
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        statuses = store.latest_replays_for_dead_letters(
            store.list_dead_letters())
        replay = statuses[1]
        assert replay is not None
        assert replay.replay_id == 2 and replay.group == GROUP


def test_api_listing_status_not_replayed_then_replayed(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=db, stream_log_dir=log_dir))
    assert client.get("/dead-letters").json() == []
    _dead_lettered_db(log_dir, db)
    rows = client.get("/dead-letters").json()
    assert len(rows) == 1
    assert rows[0]["replay_status"] == "not_replayed"
    assert rows[0]["latest_replay_id"] is None
    latest = client.get("/dead-letters/latest").json()
    assert latest["replay_status"] == "not_replayed"
    assert latest["latest_replay_id"] is None
    # Replay it; the listing flips in place.
    resp = client.post("/dead-letters/1/replay",
                       json={"corrections": {"quantity_sold": 5}})
    assert resp.status_code == 201
    rows = client.get("/dead-letters").json()
    assert len(rows) == 1
    assert rows[0]["replay_status"] == "replayed"
    assert rows[0]["latest_replay_id"] == 1
    assert client.get("/dead-letters/latest").json()["replay_status"] == "replayed"
    assert client.get("/dead-letters/latest").json()["latest_replay_id"] == 1
    # A second app instance on the same DB serves the same status.
    client2 = TestClient(create_app(db_path=db, stream_log_dir=log_dir))
    assert client2.get("/dead-letters").json()[0]["replay_status"] == "replayed"


def test_api_listing_replay_status_filter(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=db, stream_log_dir=log_dir))
    _two_dead_lettered_db(log_dir, db)
    client.post("/dead-letters/1/replay",
                json={"corrections": {"quantity_sold": 5}})  # letter #1 replayed
    rows = client.get("/dead-letters").json()
    assert [(r["record_id"], r["replay_status"]) for r in rows] == [
        (2, "not_replayed"), (1, "replayed")]
    replayed = client.get("/dead-letters",
                          params={"replay_status": "replayed"}).json()
    assert [(r["record_id"], r["latest_replay_id"]) for r in replayed] == [
        (1, 1)]
    pending = client.get("/dead-letters",
                         params={"replay_status": "not_replayed"}).json()
    assert [(r["record_id"], r["latest_replay_id"]) for r in pending] == [
        (2, None)]
    bad = client.get("/dead-letters", params={"replay_status": "nope"})
    assert bad.status_code == 422
    assert "replayed / not_replayed" in bad.json()["detail"]


def test_cli_listing_shows_replay(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    assert cli_main(["dead-letters", "--db", str(db)]) == 0
    assert "replay=none" in capsys.readouterr().out
    assert cli_main(["dead-letters", "--db", str(db), "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert len(rows) == 1
    assert rows[0]["replay_status"] == "not_replayed"
    assert rows[0]["latest_replay_id"] is None
    assert cli_main(["dead-letters", "--db", str(db),
                     "--latest", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["replay_status"] == "not_replayed"
    assert cli_main(["dead-letter-replay", "--db", str(db),
                     "--log-dir", str(log_dir), "--id", "1",
                     "--corrections", '{"quantity_sold": 5}']) == 0
    capsys.readouterr()  # drain the replay print before parsing JSON
    assert cli_main(["dead-letters", "--db", str(db)]) == 0
    assert "replay=#1" in capsys.readouterr().out
    assert cli_main(["dead-letters", "--db", str(db), "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert rows[0]["replay_status"] == "replayed"
    assert rows[0]["latest_replay_id"] == 1


def test_cli_replay_status_filter(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    cli_main(["dead-letter-replay", "--db", str(db),
              "--log-dir", str(log_dir), "--id", "1",
              "--corrections", '{"quantity_sold": 5}'])  # letter #1 replayed
    capsys.readouterr()  # drain the replay print before parsing JSON
    assert cli_main(["dead-letters", "--db", str(db),
                     "--replay-status", "replayed", "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert [(r["record_id"], r["latest_replay_id"]) for r in rows] == [(1, 1)]
    assert cli_main(["dead-letters", "--db", str(db),
                     "--replay-status", "not_replayed", "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert [(r["record_id"], r["latest_replay_id"]) for r in rows] == [(2, None)]
    assert cli_main(["dead-letters", "--db", str(db),
                     "--replay-status", "replayed"]) == 0
    assert "replay=#1" in capsys.readouterr().out
    # A filter matching nothing prints the existing no-rows line.
    assert cli_main(["dead-letters", "--db", str(db),
                     "--replay-status", "not_replayed", "--group",
                     "alerts-v1"]) == 0
    assert "No dead letters recorded." in capsys.readouterr().out
    # An unknown status is rejected by argparse (exit 2).
    with pytest.raises(SystemExit) as exc:
        cli_main(["dead-letters", "--db", str(db),
                  "--replay-status", "nope"])
    assert exc.value.code == 2
