"""M22 — replay preview by record id (dry run).

M21 added the dry run for the oldest-first replay, but an
operator working a specific letter by id still saw the
corrected payload for the first time after it was already on
the broker. M22 extends the same preview to an explicit
dead-letter id: ``dead-letter-replay --dry-run`` (and ``POST
/dead-letters/{record_id}/replay/preview``) reads the same
original record, applies the same corrections, and runs the
same validation through the shared ``_prepare_replay`` path —
then stops, publishing and recording nothing. Unlike the M21
preview there is no candidate selection: any recorded letter
can be previewed, including one that already has a replay.
A still-invalid fix comes back as a preview with ``valid``
false, not as an exception. No schema change.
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
    DEFAULT_TOPIC,
    FileLogBroker,
    consume_once,
    preview_dead_letter_replay,
    preview_oldest_dead_letter_replay,
    replay_dead_letter,
)
from tests.test_m19 import (
    GROUP,
    OTHER_GROUP,
    _stock_med002,
    _two_dead_lettered_db,
)


def _broker_state(log_dir):
    broker = FileLogBroker(log_dir)
    ends = tuple(broker.end_offset(DEFAULT_TOPIC, p)
                 for p in range(broker.num_partitions))
    return broker.lag(GROUP, DEFAULT_TOPIC), ends


def test_preview_by_id_valid_publishes_and_records_nothing(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    before = _broker_state(log_dir)
    # Letter #2, not the oldest: the by-id preview has no
    # candidate selection.
    preview = preview_dead_letter_replay(
        log_dir, db, 2, corrections={"quantity_sold": 4})
    assert preview.dead_letter_id == 2
    assert preview.group == GROUP
    assert preview.event_id == "evt-poison-2"
    assert preview.valid is True
    assert preview.validation_errors == []
    assert preview.original_event["quantity_sold"] == -3
    assert preview.corrected_event["quantity_sold"] == 4
    assert preview.errors  # the errors that dead-lettered it
    # Nothing published, nothing recorded.
    assert _broker_state(log_dir) == before
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0


def test_preview_then_replay_publishes_previewed_payload(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    _stock_med002(log_dir, db)
    preview = preview_dead_letter_replay(
        log_dir, db, 2, corrections={"quantity_sold": 4})
    assert preview.valid is True
    replay = replay_dead_letter(
        log_dir, db, 2, corrections={"quantity_sold": 4})
    # The replay published exactly the previewed payload.
    assert replay.dead_letter_id == preview.dead_letter_id
    assert replay.corrected_event == preview.corrected_event
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1
    with SqliteStore(db) as store:
        assert store.inventory["MED-002"].quantity_on_hand == 46


def test_preview_invalid_fix_reports_errors(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    before = _broker_state(log_dir)
    preview = preview_dead_letter_replay(
        log_dir, db, 1, corrections={"quantity_sold": -5})
    assert preview.valid is False
    assert preview.validation_errors
    assert any("quantity_sold" in err
               for err in preview.validation_errors)
    # The attempted overlay is shown, and nothing moved.
    assert preview.corrected_event["quantity_sold"] == -5
    assert _broker_state(log_dir) == before
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0
    # No corrections at all: the original poison payload previews
    # as invalid too.
    preview = preview_dead_letter_replay(log_dir, db, 1)
    assert preview.valid is False
    assert preview.corrected_event["quantity_sold"] == -2


def test_preview_event_id_change_is_invalid(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    preview = preview_dead_letter_replay(
        log_dir, db, 1,
        corrections={"quantity_sold": 5, "event_id": "evt-other"})
    assert preview.valid is False
    assert any("event_id" in err for err in preview.validation_errors)
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0


def test_preview_unknown_id_raises(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    with pytest.raises(ValueError, match="no dead letter recorded"):
        preview_dead_letter_replay(log_dir, db, 99,
                                   corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0


def test_preview_missing_broker_record_raises(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    # An empty log dir has no record at the letter's coordinates:
    # the preview cannot proceed and records nothing.
    with pytest.raises(ValueError, match="not in the broker log"):
        preview_dead_letter_replay(
            tmp_path / "empty-log", db, 1,
            corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0


def test_preview_group_override_matches_replay_group(tmp_path):
    """The preview reports the group a real replay would record
    under, mirroring replay_dead_letter's group override."""
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    preview = preview_dead_letter_replay(
        log_dir, db, 1, corrections={"quantity_sold": 5},
        group=OTHER_GROUP)
    assert preview.valid is True
    assert preview.group == OTHER_GROUP
    replay = replay_dead_letter(
        log_dir, db, 1, corrections={"quantity_sold": 5},
        group=OTHER_GROUP)
    assert replay.group == preview.group
    assert replay.corrected_event == preview.corrected_event


def test_preview_already_replayed_letter_still_previews(tmp_path):
    """No candidate selection: a letter with a replay in flight
    is skipped by the M21 oldest-first preview but can still be
    previewed by id."""
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    preview = preview_dead_letter_replay(
        log_dir, db, 1, corrections={"quantity_sold": 7})
    assert preview.dead_letter_id == 1
    assert preview.valid is True
    assert preview.corrected_event["quantity_sold"] == 7
    with SqliteStore(db) as store:
        # Still just the one real replay; the preview added none.
        assert store.count_dead_letter_replays() == 1


def test_preview_by_id_matches_oldest_preview(tmp_path):
    """For the same letter and corrections, the M22 by-id
    preview and the M21 oldest-first preview agree field for
    field."""
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    by_id = preview_dead_letter_replay(
        log_dir, db, 1, corrections={"quantity_sold": 5})
    oldest = preview_oldest_dead_letter_replay(
        log_dir, db, GROUP, corrections={"quantity_sold": 5})
    assert by_id.to_dict() == oldest.to_dict()


def test_api_preview(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=str(db),
                                   stream_log_dir=str(log_dir)))
    # Unknown id: 404; corrections must be an object: 422.
    assert client.post("/dead-letters/99/replay/preview",
                       json={}).status_code == 404
    _two_dead_lettered_db(log_dir, db)
    assert client.post("/dead-letters/1/replay/preview",
                       json={"corrections": [1]}).status_code == 422
    # A still-invalid fix is a 200 preview with valid false.
    resp = client.post("/dead-letters/1/replay/preview",
                       json={"corrections": {"quantity_sold": -5}})
    assert resp.status_code == 200
    body = resp.json()
    assert body["dry_run"] is True
    assert body["valid"] is False
    assert body["validation_errors"]
    assert body["dead_letter_id"] == 1
    # A good fix previews valid, and records nothing.
    resp = client.post("/dead-letters/2/replay/preview",
                       json={"corrections": {"quantity_sold": 4}})
    assert resp.status_code == 200
    body = resp.json()
    assert body["valid"] is True
    assert body["dead_letter_id"] == 2
    assert body["corrected_event"]["quantity_sold"] == 4
    assert body["original_event"]["quantity_sold"] == -3
    assert client.get("/dead-letter-replays").json() == []
    # The real replay publishes exactly the previewed payload.
    resp = client.post("/dead-letters/2/replay",
                       json={"corrections": {"quantity_sold": 4}})
    assert resp.status_code == 201
    assert resp.json()["dead_letter_id"] == body["dead_letter_id"]
    assert resp.json()["corrected_event"] == body["corrected_event"]


def test_api_preview_without_broker(tmp_path):
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=str(db)))
    assert client.post("/dead-letters/1/replay/preview",
                       json={}).status_code == 503


def test_cli_dry_run(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    with SqliteStore(db):
        pass  # create the (empty) store file; the CLI errors on a missing DB
    # Unknown id: exit 2.
    assert cli_main(["dead-letter-replay", "--db", str(db),
                     "--log-dir", str(log_dir), "--id", "99",
                     "--dry-run"]) == 2
    assert "no dead letter recorded" in capsys.readouterr().out
    _two_dead_lettered_db(log_dir, db)
    assert cli_main(["dead-letter-replay", "--db", str(db),
                     "--log-dir", str(log_dir), "--id", "2",
                     "--corrections", '{"quantity_sold": 4}',
                     "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "Preview (dry run)" in out
    assert "dead letter #2" in out
    assert "validation: valid" in out
    assert "nothing published" in out
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0
    # An invalid fix previews with exit 0 and INVALID named.
    assert cli_main(["dead-letter-replay", "--db", str(db),
                     "--log-dir", str(log_dir), "--id", "1",
                     "--corrections", '{"quantity_sold": -5}',
                     "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "validation: INVALID" in out
    # --json prints the preview as JSON.
    assert cli_main(["dead-letter-replay", "--db", str(db),
                     "--log-dir", str(log_dir), "--id", "2",
                     "--corrections", '{"quantity_sold": 4}',
                     "--dry-run", "--json"]) == 0
    body = json.loads(capsys.readouterr().out)
    assert body["dry_run"] is True
    assert body["dead_letter_id"] == 2
    assert body["valid"] is True
    # The real replay still works on the same letter afterwards.
    assert cli_main(["dead-letter-replay", "--db", str(db),
                     "--log-dir", str(log_dir), "--id", "2",
                     "--corrections", '{"quantity_sold": 4}']) == 0
    assert "replay #1" in capsys.readouterr().out
