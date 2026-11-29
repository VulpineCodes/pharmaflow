"""M20 — oldest-first replay.

M19 showed how long the oldest unfixed poison event has waited,
but an operator still had to look up a record id from the
listing before replaying anything. M20 closes that loop:
``dead-letter-replay-oldest --group G`` (and ``POST
/dead-letters/replay-oldest``) replays the group's oldest
recorded dead letter that has no replay for its own group yet,
so the queue can be worked in age order with no id lookup.

Which letter counts as "oldest" is a deliberate choice: a letter
whose latest replay is still pending already has a replay in
flight, and replaying it again would only publish a duplicate
the consumer dedupes by event id, so it is skipped; a letter
whose replay was dead-lettered again is superseded by the new
dead letter that failure produced, so that new row is the
candidate instead. This is narrower than M19's "unresolved"
(``not_replayed`` or ``pending``): the M19 age gauge answers
how long the oldest unfixed poison event has waited, while
replay-oldest answers which letter still needs a replay action.
A replay recorded for a different group never counts for this
group. No schema change: the selection is one query over the
M12/M13 tables (schema v6), and the replay itself is the same
M13 re-publish, validated through the same ``parse_event`` rules.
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
    EventValidationError,
    FileLogBroker,
    StockReceived,
    consume_once,
    replay_dead_letter,
    replay_oldest_dead_letter,
)
from tests.test_m19 import (
    GROUP,
    OTHER_GROUP,
    T0,
    T1,
    _pin_recorded_at,
    _seed_stock_plus_poison_sale,
    _state_failure_db,
    _stock_med002,
    _two_dead_lettered_db,
)


def test_empty_store_returns_none(tmp_path):
    db = tmp_path / "pharma.db"
    with SqliteStore(db) as store:
        assert store.oldest_unreplayed_dead_letter(GROUP) is None
        assert store.oldest_unreplayed_dead_letter("no-such-group") is None
    with pytest.raises(ValueError, match="no unreplayed dead letter"):
        replay_oldest_dead_letter(tmp_path / "log", db, GROUP)


def test_oldest_unreplayed_is_earliest(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    _pin_recorded_at(db, 1, T0)
    _pin_recorded_at(db, 2, T1)
    with SqliteStore(db) as store:
        # Letter #1 is older (T0) than #2 (T1).
        oldest = store.oldest_unreplayed_dead_letter(GROUP)
        assert oldest is not None and oldest.record_id == 1
        assert oldest.recorded_at == T0
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        # After #1 is replayed, the oldest unreplayed is #2.
        oldest = store.oldest_unreplayed_dead_letter(GROUP)
        assert oldest is not None and oldest.record_id == 2
        assert oldest.recorded_at == T1


def test_pending_letter_is_skipped(tmp_path):
    """The M20/M19 distinction: a pending letter (replayed, not
    consumed yet) already has a replay in flight, so replay-oldest
    skips it and takes the next letter that still needs a replay."""
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    _pin_recorded_at(db, 1, T0)
    _pin_recorded_at(db, 2, T1)
    with SqliteStore(db) as store:
        # Letter #1 is older but pending; the candidate is #2.
        oldest = store.oldest_unreplayed_dead_letter(GROUP)
        assert oldest is not None and oldest.record_id == 2
    replay = replay_oldest_dead_letter(log_dir, db, GROUP,
                                       corrections={"quantity_sold": 4})
    assert replay.dead_letter_id == 2
    # Now both are replayed: nothing left to replay.
    with SqliteStore(db) as store:
        assert store.oldest_unreplayed_dead_letter(GROUP) is None
    with pytest.raises(ValueError, match="no unreplayed dead letter"):
        replay_oldest_dead_letter(log_dir, db, GROUP)


def test_dead_lettered_again_letter_is_superseded(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _state_failure_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1)  # unchanged: still unknown SKU
    result = consume_once(log_dir, db, group=GROUP)
    assert result.dlq == 1
    assert result.dead_letter_ids == [2]
    _pin_recorded_at(db, 1, T0)
    _pin_recorded_at(db, 2, T1)
    with SqliteStore(db) as store:
        # Letter #1 is dead_lettered (its replay failed again);
        # the candidate is the new row #2, not #1, even though
        # #1 is older.
        oldest = store.oldest_unreplayed_dead_letter(GROUP)
        assert oldest is not None and oldest.record_id == 2


def test_other_group_replay_does_not_count(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5},
                       group=OTHER_GROUP)
    with SqliteStore(db) as store:
        # The replay was recorded for the other group, so letter
        # #1 is still unreplayed for its own group.
        oldest = store.oldest_unreplayed_dead_letter(GROUP)
        assert oldest is not None and oldest.record_id == 1
        # And the other group has no letters of its own here.
        assert store.oldest_unreplayed_dead_letter(OTHER_GROUP) is None


def test_tiebreak_by_id(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    _pin_recorded_at(db, 1, T0)
    _pin_recorded_at(db, 2, T0)
    with SqliteStore(db) as store:
        # Same recorded_at: the lower record id wins, so the
        # order is deterministic.
        oldest = store.oldest_unreplayed_dead_letter(GROUP)
        assert oldest is not None and oldest.record_id == 1


def test_replay_oldest_applies_in_age_order(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    _pin_recorded_at(db, 1, T0)
    _pin_recorded_at(db, 2, T1)
    replay = replay_oldest_dead_letter(log_dir, db, GROUP,
                                       corrections={"quantity_sold": 5})
    assert replay.dead_letter_id == 1 and replay.replay_id == 1
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1
    with SqliteStore(db) as store:
        assert store.inventory["MED-001"].quantity_on_hand == 95
    _stock_med002(log_dir, db)
    replay = replay_oldest_dead_letter(log_dir, db, GROUP,
                                       corrections={"quantity_sold": 4})
    assert replay.dead_letter_id == 2 and replay.replay_id == 2
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1
    with SqliteStore(db) as store:
        assert store.inventory["MED-002"].quantity_on_hand == 46


def test_still_invalid_corrections_record_nothing(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    with pytest.raises(EventValidationError):
        replay_oldest_dead_letter(log_dir, db, GROUP,
                                  corrections={"quantity_sold": -5})
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0
        # The letter stays replayable: still the oldest candidate.
        oldest = store.oldest_unreplayed_dead_letter(GROUP)
        assert oldest is not None and oldest.record_id == 1


def test_oldest_matches_listing_classification(tmp_path):
    """Cross-check: the letter replay-oldest picks is the oldest
    letter the M17 listing classifies not_replayed, so the two
    views cannot disagree."""
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    consume_once(log_dir, db, group=GROUP)
    replay_dead_letter(log_dir, db, 2, corrections={"quantity_sold": 4})
    _pin_recorded_at(db, 1, T0)
    _pin_recorded_at(db, 2, T1)
    with SqliteStore(db) as store:
        letters = store.list_dead_letters()
        pairs = store.latest_replay_outcomes_for_dead_letters(letters)
        not_replayed = [letter for letter in letters
                        if pairs[letter.record_id][0] is None]
        assert [letter.record_id for letter in not_replayed] == []
        # Nothing unreplayed: replay-oldest has nothing to do.
        assert store.oldest_unreplayed_dead_letter(GROUP) is None


def test_api_replay_oldest(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=str(db),
                                   stream_log_dir=str(log_dir)))
    # No letters yet: 404, and the group is required (422).
    assert client.post("/dead-letters/replay-oldest",
                       json={"group": GROUP}).status_code == 404
    assert client.post("/dead-letters/replay-oldest",
                       json={}).status_code == 422
    assert client.post("/dead-letters/replay-oldest",
                       json={"group": ""}).status_code == 422
    assert client.post("/dead-letters/replay-oldest",
                       json={"group": GROUP,
                             "corrections": [1]}).status_code == 422
    assert client.post("/dead-letters/replay-oldest",
                       json={"group": "no-such-group"}).status_code == 404
    _two_dead_lettered_db(log_dir, db)
    # A still-invalid correction is a 422 and records nothing.
    assert client.post("/dead-letters/replay-oldest",
                       json={"group": GROUP,
                             "corrections": {"quantity_sold": -5}}
                       ).status_code == 422
    assert client.get("/dead-letter-replays").json() == []
    resp = client.post("/dead-letters/replay-oldest",
                       json={"group": GROUP,
                             "corrections": {"quantity_sold": 5}})
    assert resp.status_code == 201
    assert resp.json()["dead_letter_id"] == 1
    assert resp.json()["replay_id"] == 1
    assert resp.json()["outcome"] == "pending"
    resp = client.post("/dead-letters/replay-oldest",
                       json={"group": GROUP,
                             "corrections": {"quantity_sold": 4}})
    assert resp.status_code == 201
    assert resp.json()["dead_letter_id"] == 2
    assert resp.json()["replay_id"] == 2
    # Both letters now replayed: the third call is a 404.
    assert client.post("/dead-letters/replay-oldest",
                       json={"group": GROUP}).status_code == 404
    # A second app instance on the same DB serves the same history.
    client2 = TestClient(create_app(db_path=str(db),
                                    stream_log_dir=str(log_dir)))
    rows = client2.get("/dead-letter-replays").json()
    assert [(r["dead_letter_id"], r["replay_id"]) for r in rows] == [
        (2, 2), (1, 1)]


def test_api_replay_oldest_without_broker(tmp_path):
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=str(db)))
    assert client.post("/dead-letters/replay-oldest",
                       json={"group": GROUP}).status_code == 503


def test_cli_replay_oldest(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    with SqliteStore(db):
        pass  # create the (empty) store file; the CLI errors on a missing DB
    # Nothing to replay yet: exit 2.
    assert cli_main(["dead-letter-replay-oldest", "--db", str(db),
                     "--log-dir", str(log_dir),
                     "--group", GROUP]) == 2
    assert "no unreplayed dead letter" in capsys.readouterr().out
    _two_dead_lettered_db(log_dir, db)
    # Bad JSON corrections: exit 2, records nothing.
    assert cli_main(["dead-letter-replay-oldest", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--corrections", "{not json"]) == 2
    assert cli_main(["dead-letter-replay-oldest", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--corrections", '{"quantity_sold": 5}']) == 0
    out = capsys.readouterr().out
    assert "oldest unreplayed dead letter #1" in out
    assert "replay #1" in out
    assert cli_main(["dead-letter-replay-oldest", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--corrections", '{"quantity_sold": 4}']) == 0
    out = capsys.readouterr().out
    assert "oldest unreplayed dead letter #2" in out
    assert "replay #2" in out
    # Both letters now replayed: exit 2.
    assert cli_main(["dead-letter-replay-oldest", "--db", str(db),
                     "--log-dir", str(log_dir),
                     "--group", GROUP]) == 2
    assert "no unreplayed dead letter" in capsys.readouterr().out
