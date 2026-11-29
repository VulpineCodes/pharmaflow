"""M17 — replay outcome on the dead-letter listing.

M16 made the dead-letter listing say whether each letter had been
replayed, but not whether the replay worked: a letter whose replay
was applied and one whose replay was dead-lettered again both read
``"replayed"``, and the operator had to cross-reference the replay
listing (M15) to learn which was which. M17 attaches the latest
replay's outcome — ``"not_replayed"`` / ``"pending"`` /
``"applied"`` / ``"duplicate"`` / ``"dead_lettered"`` — to every
dead-letter response, in the same two one-query lookups M15/M16
already use, and adds a ``?replay_outcome=`` / ``--replay-outcome``
filter so one call answers the queue.

No schema change: the replay rows (M13) and outcome rows (M14)
already exist (schema v6). The outcome is derived at read time by
``SqliteStore.latest_replay_outcomes_for_dead_letters``, which
pairs each dead letter with its latest replay for its own group
and that replay's latest outcome for its group. A dead letter
replayed twice maps to the *newer* replay and *its* outcome; an
outcome recorded for a different group never leaks into a dead
letter's status (the same scoping rule as M15/M16).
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


def _state_failure_db(log_dir: Path, db: Path) -> int:
    """One valid receipt + one sale for an unknown SKU (MED-009):
    a state failure at apply time, not a parse failure, so the
    replay succeeds unchanged and the next consume dead-letters
    it again as a new row. Returns dead letter #1."""
    producer = EventProducer(FileLogBroker(log_dir))
    producer.publish(StockReceived(event_id="evt-1", sku="MED-001",
                                   product_name="Paracetamol 500mg 100 tabs",
                                   quantity=100, reorder_point=20, unit_cost=4.50))
    producer.publish_raw(
        {"event_type": "SaleRecorded", "event_id": "evt-unknown-sku",
         "sale_id": "S-11", "sku": "MED-009", "quantity_sold": 5,
         "unit_price": 6.00},
        key="MED-009")
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1 and result.dlq == 1
    assert result.dead_letter_ids == [1]
    return 1


def test_latest_pairs_empty_input(tmp_path):
    db = tmp_path / "pharma.db"
    with SqliteStore(db) as store:
        assert store.latest_replay_outcomes_for_dead_letters([]) == {}


def test_unreplayed_dead_letter_maps_to_none_pair(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    with SqliteStore(db) as store:
        pairs = store.latest_replay_outcomes_for_dead_letters(
            store.list_dead_letters())
        assert pairs == {1: (None, None)}


def test_replayed_not_consumed_maps_to_pending(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        pairs = store.latest_replay_outcomes_for_dead_letters(
            store.list_dead_letters())
        replay, outcome = pairs[1]
        assert replay is not None
        assert replay.replay_id == 1
        assert replay.dead_letter_id == 1 and replay.group == GROUP
        assert outcome is None  # pending: replayed, not consumed yet


def test_applied_outcome_after_consume(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1
    with SqliteStore(db) as store:
        pairs = store.latest_replay_outcomes_for_dead_letters(
            store.list_dead_letters())
        replay, outcome = pairs[1]
        assert replay is not None and replay.replay_id == 1
        assert outcome is not None
        assert outcome.outcome == "applied"
        assert outcome.replay_id == 1 and outcome.group == GROUP
        assert outcome.new_dead_letter_id is None


def test_double_replay_maps_to_newer_replay_outcome(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1 and result.duplicates == 1
    with SqliteStore(db) as store:
        pairs = store.latest_replay_outcomes_for_dead_letters(
            store.list_dead_letters())
        replay, outcome = pairs[1]
        # The letter's status follows the NEWER replay (#2), whose
        # outcome is duplicate — not the older replay's applied.
        assert replay is not None and replay.replay_id == 2
        assert outcome is not None
        assert outcome.outcome == "duplicate"
        assert outcome.replay_id == 2


def test_dead_lettered_again_outcome(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _state_failure_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1)  # unchanged: still unknown SKU
    result = consume_once(log_dir, db, group=GROUP)
    assert result.dlq == 1
    assert result.dead_letter_ids == [2]
    with SqliteStore(db) as store:
        pairs = store.latest_replay_outcomes_for_dead_letters(
            store.list_dead_letters())
        replay, outcome = pairs[1]
        assert replay is not None and replay.replay_id == 1
        assert outcome is not None
        assert outcome.outcome == "dead_lettered"
        assert outcome.new_dead_letter_id == 2
        # The new dead letter itself has not been replayed.
        assert pairs[2] == (None, None)


def test_other_group_replay_does_not_leak(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    # A replay recorded for another group (the CLI --group override)
    # must not decide this dead letter's status or outcome.
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5},
                       group=OTHER_GROUP)
    with SqliteStore(db) as store:
        pairs = store.latest_replay_outcomes_for_dead_letters(
            store.list_dead_letters())
        assert pairs == {1: (None, None)}
    # Replaying for the letter's own group now pairs it, pending.
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        pairs = store.latest_replay_outcomes_for_dead_letters(
            store.list_dead_letters())
        replay, outcome = pairs[1]
        assert replay is not None
        assert replay.replay_id == 2 and replay.group == GROUP
        assert outcome is None
    # The group's consume applies the other group's replayed event
    # and duplicates its own: the outcome recorded is the duplicate
    # for replay #2, and the other group's replay never appears.
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1 and result.duplicates == 1
    with SqliteStore(db) as store:
        pairs = store.latest_replay_outcomes_for_dead_letters(
            store.list_dead_letters())
        replay, outcome = pairs[1]
        assert replay is not None and replay.replay_id == 2
        assert outcome is not None and outcome.outcome == "duplicate"


def test_api_listing_outcome_lifecycle(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=db, stream_log_dir=log_dir))
    assert client.get("/dead-letters").json() == []
    _dead_lettered_db(log_dir, db)
    rows = client.get("/dead-letters").json()
    assert len(rows) == 1
    assert rows[0]["replay_status"] == "not_replayed"
    assert rows[0]["latest_replay_id"] is None
    assert rows[0]["replay_outcome"] == "not_replayed"
    latest = client.get("/dead-letters/latest").json()
    assert latest["replay_outcome"] == "not_replayed"
    # Replay it; the listing flips to pending, not applied.
    resp = client.post("/dead-letters/1/replay",
                       json={"corrections": {"quantity_sold": 5}})
    assert resp.status_code == 201
    rows = client.get("/dead-letters").json()
    assert rows[0]["replay_status"] == "replayed"
    assert rows[0]["latest_replay_id"] == 1
    assert rows[0]["replay_outcome"] == "pending"
    assert client.get("/dead-letters/latest").json()["replay_outcome"] == "pending"
    # Consume; the listing now says the fix worked.
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1
    rows = client.get("/dead-letters").json()
    assert rows[0]["replay_outcome"] == "applied"
    assert client.get("/dead-letters/latest").json()["replay_outcome"] == "applied"
    # A second app instance on the same DB serves the same outcome.
    client2 = TestClient(create_app(db_path=db, stream_log_dir=log_dir))
    assert client2.get("/dead-letters").json()[0]["replay_outcome"] == "applied"


def test_api_listing_replay_outcome_filter(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=db, stream_log_dir=log_dir))
    _two_dead_lettered_db(log_dir, db)
    client.post("/dead-letters/1/replay",
                json={"corrections": {"quantity_sold": 5}})  # letter #1 replayed
    rows = client.get("/dead-letters").json()
    assert [(r["record_id"], r["replay_outcome"]) for r in rows] == [
        (2, "not_replayed"), (1, "pending")]
    pending = client.get("/dead-letters",
                         params={"replay_outcome": "pending"}).json()
    assert [(r["record_id"], r["latest_replay_id"]) for r in pending] == [(1, 1)]
    not_replayed = client.get(
        "/dead-letters", params={"replay_outcome": "not_replayed"}).json()
    assert [(r["record_id"], r["latest_replay_id"]) for r in not_replayed] == [
        (2, None)]
    assert client.get("/dead-letters",
                      params={"replay_outcome": "applied"}).json() == []
    assert client.get("/dead-letters",
                      params={"replay_outcome": "duplicate"}).json() == []
    assert client.get("/dead-letters",
                      params={"replay_outcome": "dead_lettered"}).json() == []
    # The two filters compose: replayed AND applied is empty while
    # the replay is still pending.
    assert client.get("/dead-letters",
                      params={"replay_status": "replayed",
                              "replay_outcome": "applied"}).json() == []
    assert client.get("/dead-letters",
                      params={"replay_status": "replayed",
                              "replay_outcome": "pending"}).json()[0]["record_id"] == 1
    # Consume; applied now matches, pending is empty.
    consume_once(log_dir, db, group=GROUP)
    applied = client.get("/dead-letters",
                         params={"replay_outcome": "applied"}).json()
    assert [(r["record_id"], r["replay_status"]) for r in applied] == [
        (1, "replayed")]
    assert client.get("/dead-letters",
                      params={"replay_outcome": "pending"}).json() == []
    bad = client.get("/dead-letters", params={"replay_outcome": "nope"})
    assert bad.status_code == 422
    assert "not_replayed / pending / applied / duplicate / dead_lettered" in bad.json()["detail"]


def test_cli_listing_shows_outcome(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    assert cli_main(["dead-letters", "--db", str(db)]) == 0
    out = capsys.readouterr().out
    assert "replay=none" in out
    assert "outcome=not_replayed" in out
    assert cli_main(["dead-letters", "--db", str(db), "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert len(rows) == 1
    assert rows[0]["replay_status"] == "not_replayed"
    assert rows[0]["latest_replay_id"] is None
    assert rows[0]["replay_outcome"] == "not_replayed"
    assert cli_main(["dead-letters", "--db", str(db),
                     "--latest", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["replay_outcome"] == "not_replayed"
    assert cli_main(["dead-letter-replay", "--db", str(db),
                     "--log-dir", str(log_dir), "--id", "1",
                     "--corrections", '{"quantity_sold": 5}']) == 0
    capsys.readouterr()  # drain the replay print before parsing JSON
    assert cli_main(["dead-letters", "--db", str(db)]) == 0
    out = capsys.readouterr().out
    assert "replay=#1" in out
    assert "outcome=pending" in out
    assert cli_main(["dead-letters", "--db", str(db), "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert rows[0]["replay_outcome"] == "pending"
    assert rows[0]["latest_replay_id"] == 1
    consume_once(log_dir, db, group=GROUP)
    assert cli_main(["dead-letters", "--db", str(db)]) == 0
    assert "outcome=applied" in capsys.readouterr().out
    assert cli_main(["dead-letters", "--db", str(db), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["replay_outcome"] == "applied"


def test_cli_replay_outcome_filter(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    cli_main(["dead-letter-replay", "--db", str(db),
              "--log-dir", str(log_dir), "--id", "1",
              "--corrections", '{"quantity_sold": 5}'])  # letter #1 replayed
    capsys.readouterr()  # drain the replay print before parsing JSON
    assert cli_main(["dead-letters", "--db", str(db),
                     "--replay-outcome", "pending", "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert [(r["record_id"], r["latest_replay_id"]) for r in rows] == [(1, 1)]
    assert cli_main(["dead-letters", "--db", str(db),
                     "--replay-outcome", "not_replayed", "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert [(r["record_id"], r["latest_replay_id"]) for r in rows] == [(2, None)]
    assert cli_main(["dead-letters", "--db", str(db),
                     "--replay-outcome", "applied", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == []
    assert cli_main(["dead-letters", "--db", str(db),
                     "--replay-outcome", "pending"]) == 0
    out = capsys.readouterr().out
    assert "replay=#1" in out and "outcome=pending" in out
    # The two filters compose.
    assert cli_main(["dead-letters", "--db", str(db),
                     "--replay-status", "replayed",
                     "--replay-outcome", "pending", "--json"]) == 0
    assert [r["record_id"] for r in json.loads(capsys.readouterr().out)] == [1]
    assert cli_main(["dead-letters", "--db", str(db),
                     "--replay-status", "not_replayed",
                     "--replay-outcome", "pending", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == []
    # A filter matching nothing prints the existing no-rows line.
    assert cli_main(["dead-letters", "--db", str(db),
                     "--replay-outcome", "applied"]) == 0
    assert "No dead letters recorded." in capsys.readouterr().out
    # An unknown outcome is rejected by argparse (exit 2).
    with pytest.raises(SystemExit) as exc:
        cli_main(["dead-letters", "--db", str(db),
                  "--replay-outcome", "nope"])
    assert exc.value.code == 2
