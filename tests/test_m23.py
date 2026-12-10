"""M23 — batch replay of payload-valid letters.

M20-M22 made single replays precise (oldest-first, previews),
but clearing a queue after a state fix still meant replaying
letters one at a time. M23 adds the no-judgment sweep:
``dead-letter-replay-batch`` (and ``POST
/dead-letters/replay-batch``) examines a group's unreplayed
dead letters oldest first, up to a limit, and re-publishes
each whose payload already passes the M22 preview test with
no corrections. Letters needing corrections are skipped and
reported with their validation errors, not replayed, and one
unreadable letter never aborts the batch. No corrections are
accepted and no schema change: each replayed letter goes
through the same publish and recording path as M13.
"""
import json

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
    replay_valid_dead_letters,
)
from tests.test_m19 import GROUP, _state_failure_db, _two_dead_lettered_db


def _mixed_db(log_dir, db):
    """Dead letter #1: state failure (sale for unknown MED-009,
    payload valid). Dead letter #2: poison (quantity -3,
    payload invalid). Returns [1, 2]."""
    _state_failure_db(log_dir, db)
    producer = EventProducer(FileLogBroker(log_dir))
    producer.publish_raw(
        {"event_type": "SaleRecorded", "event_id": "evt-poison-2",
         "sale_id": "S-12", "sku": "MED-001", "quantity_sold": -3,
         "unit_price": 2.00},
        key="MED-001")
    result = consume_once(log_dir, db, group=GROUP)
    assert result.dlq == 1 and result.dead_letter_ids == [2]
    return [1, 2]


def _stock_med009(log_dir, db):
    producer = EventProducer(FileLogBroker(log_dir))
    producer.publish(StockReceived(event_id="evt-med009", sku="MED-009",
                                   product_name="Ibuprofen 200mg 50 tabs",
                                   quantity=40, reorder_point=10,
                                   unit_cost=3.00))
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1 and result.dlq == 0


def test_batch_replays_valid_skips_invalid(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _mixed_db(log_dir, db)
    _stock_med009(log_dir, db)
    result = replay_valid_dead_letters(log_dir, db, GROUP)
    assert result.examined == 2
    assert result.replayed == 1 and result.skipped == 1
    replayed, skipped = result.entries
    assert replayed.dead_letter_id == 1
    assert replayed.status == "replayed"
    assert replayed.replay_id == 1
    assert skipped.dead_letter_id == 2
    assert skipped.status == "skipped"
    assert any("quantity_sold" in err for err in skipped.errors)
    # The replayed letter applies on the next consume; the
    # skipped letter recorded nothing and stays replayable.
    consume = consume_once(log_dir, db, group=GROUP)
    assert consume.applied == 1
    with SqliteStore(db) as store:
        assert store.inventory["MED-009"].quantity_on_hand == 35
        assert store.count_dead_letter_replays() == 1
    replay = replay_dead_letter(log_dir, db, 2,
                                corrections={"quantity_sold": 3})
    assert replay.replay_id == 2


def test_batch_limit_caps_examined_oldest_first(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _mixed_db(log_dir, db)
    result = replay_valid_dead_letters(log_dir, db, GROUP, limit=1)
    assert result.limit == 1
    assert result.examined == 1
    assert result.entries[0].dead_letter_id == 1
    assert result.entries[0].status == "replayed"
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 1


def test_batch_second_run_skips_replayed_letter(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _mixed_db(log_dir, db)
    first = replay_valid_dead_letters(log_dir, db, GROUP)
    assert first.replayed == 1 and first.skipped == 1
    # Letter #1 now has a replay in flight, so it is no longer
    # a candidate; letter #2 is examined again and still needs
    # corrections.
    second = replay_valid_dead_letters(log_dir, db, GROUP)
    assert second.examined == 1
    assert second.entries[0].dead_letter_id == 2
    assert second.entries[0].status == "skipped"
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 1


def test_batch_empty_queue_is_empty_result(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    with SqliteStore(db):
        pass
    result = replay_valid_dead_letters(log_dir, db, GROUP)
    assert result.examined == 0
    assert result.replayed == 0 and result.skipped == 0
    assert result.to_dict()["entries"] == []


def test_batch_unreadable_letter_skipped_not_fatal(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _mixed_db(log_dir, db)
    # An empty log dir: neither letter can be read back. Both
    # are skipped with the structural error; nothing raises.
    result = replay_valid_dead_letters(tmp_path / "empty-log", db, GROUP)
    assert result.examined == 2
    assert result.replayed == 0 and result.skipped == 2
    assert all("not in the broker log" in e.errors[0]
               for e in result.entries)
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0


def test_batch_limit_validation(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    with SqliteStore(db):
        pass
    with pytest.raises(ValueError, match="positive integer"):
        replay_valid_dead_letters(log_dir, db, GROUP, limit=0)
    with pytest.raises(ValueError, match="positive integer"):
        replay_valid_dead_letters(log_dir, db, GROUP, limit="5")
    # Above the cap it clamps instead of failing.
    result = replay_valid_dead_letters(log_dir, db, GROUP, limit=500)
    assert result.limit == 100


def test_store_unreplayed_dead_letters_order(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    with SqliteStore(db) as store:
        letters = store.unreplayed_dead_letters(GROUP)
        assert [letter.record_id for letter in letters] == [1, 2]
        assert store.unreplayed_dead_letters(GROUP, limit=1)[0].record_id == 1
        assert store.unreplayed_dead_letters("nope") == []
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        letters = store.unreplayed_dead_letters(GROUP)
        assert [letter.record_id for letter in letters] == [2]


def test_api_batch(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=str(db),
                                   stream_log_dir=str(log_dir)))
    # Empty queue: a 200 empty report, not a 404.
    resp = client.post("/dead-letters/replay-batch",
                       json={"group": GROUP})
    assert resp.status_code == 200
    assert resp.json()["examined"] == 0
    # Group required; limit must be a positive integer.
    assert client.post("/dead-letters/replay-batch",
                       json={}).status_code == 422
    assert client.post("/dead-letters/replay-batch",
                       json={"group": GROUP,
                             "limit": 0}).status_code == 422
    assert client.post("/dead-letters/replay-batch",
                       json={"group": GROUP,
                             "limit": "5"}).status_code == 422
    _mixed_db(log_dir, db)
    resp = client.post("/dead-letters/replay-batch",
                       json={"group": GROUP})
    assert resp.status_code == 200
    body = resp.json()
    assert body["examined"] == 2
    assert body["replayed"] == 1 and body["skipped"] == 1
    assert body["entries"][0]["status"] == "replayed"
    assert body["entries"][0]["replay_id"] == 1
    assert body["entries"][1]["status"] == "skipped"
    assert body["entries"][1]["errors"]
    replays = client.get("/dead-letter-replays").json()
    assert len(replays) == 1
    assert replays[0]["dead_letter_id"] == 1


def test_api_batch_without_broker(tmp_path):
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=str(db)))
    assert client.post("/dead-letters/replay-batch",
                       json={"group": GROUP}).status_code == 503


def test_cli_batch(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    with SqliteStore(db):
        pass
    assert cli_main(["dead-letter-replay-batch", "--db", str(db),
                     "--log-dir", str(log_dir),
                     "--group", GROUP]) == 0
    assert "No unreplayed dead letters" in capsys.readouterr().out
    _mixed_db(log_dir, db)
    assert cli_main(["dead-letter-replay-batch", "--db", str(db),
                     "--log-dir", str(log_dir),
                     "--group", GROUP]) == 0
    out = capsys.readouterr().out
    assert "Replayed dead letter #1" in out
    assert "Skipped dead letter #2" in out
    assert "examined=2 replayed=1 skipped=1" in out
    # --json prints the batch report as JSON.
    assert cli_main(["dead-letter-replay-batch", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--json"]) == 0
    body = json.loads(capsys.readouterr().out)
    assert body["examined"] == 1  # only the skipped letter remains
    assert body["entries"][0]["dead_letter_id"] == 2
    assert body["entries"][0]["status"] == "skipped"
    # A bad limit is exit 2.
    assert cli_main(["dead-letter-replay-batch", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--limit", "0"]) == 2
