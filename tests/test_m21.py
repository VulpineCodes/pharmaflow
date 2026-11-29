"""M21 — oldest-first replay preview (dry run).

M20 let an operator replay a group's oldest unreplayed dead
letter without knowing its id, but the first time the operator
saw the corrected payload was after it was already on the
broker. M21 adds the dry run: ``dead-letter-replay-oldest
--dry-run`` (and ``POST /dead-letters/replay-oldest/preview``)
selects the same letter, reads the same original record,
applies the same corrections, and runs the same validation —
then stops, publishing and recording nothing. A still-invalid
fix comes back as a preview with ``valid`` false and the
validation errors, not as an exception, so the operator sees
the attempted payload and why it would fail. The preview and
the real replay share one preparation path
(``_prepare_replay``), so a valid preview's corrected payload
is exactly what the replay publishes. No schema change.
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
    preview_oldest_dead_letter_replay,
    replay_dead_letter,
    replay_oldest_dead_letter,
)
from tests.test_m19 import (
    GROUP,
    T0,
    T1,
    _pin_recorded_at,
    _state_failure_db,
    _two_dead_lettered_db,
)


def _broker_state(log_dir):
    broker = FileLogBroker(log_dir)
    ends = tuple(broker.end_offset(DEFAULT_TOPIC, p)
                 for p in range(broker.num_partitions))
    return broker.lag(GROUP, DEFAULT_TOPIC), ends


def test_preview_valid_publishes_and_records_nothing(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    _pin_recorded_at(db, 1, T0)
    _pin_recorded_at(db, 2, T1)
    before = _broker_state(log_dir)
    preview = preview_oldest_dead_letter_replay(
        log_dir, db, GROUP, corrections={"quantity_sold": 5})
    assert preview.dead_letter_id == 1
    assert preview.group == GROUP
    assert preview.event_id == "evt-poison-1"
    assert preview.valid is True
    assert preview.validation_errors == []
    assert preview.original_event["quantity_sold"] == -2
    assert preview.corrected_event["quantity_sold"] == 5
    assert preview.recorded_at == T0
    assert preview.errors  # the errors that dead-lettered it
    # Nothing published, nothing recorded: broker state identical,
    # no replay rows, and letter #1 is still the candidate.
    assert _broker_state(log_dir) == before
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0
        oldest = store.oldest_unreplayed_dead_letter(GROUP)
        assert oldest is not None and oldest.record_id == 1


def test_preview_then_replay_publishes_previewed_payload(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    preview = preview_oldest_dead_letter_replay(
        log_dir, db, GROUP, corrections={"quantity_sold": 5})
    assert preview.valid is True
    replay = replay_oldest_dead_letter(
        log_dir, db, GROUP, corrections={"quantity_sold": 5})
    # The replay acted on the previewed letter and published
    # exactly the previewed payload.
    assert replay.dead_letter_id == preview.dead_letter_id
    assert replay.corrected_event == preview.corrected_event
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1
    with SqliteStore(db) as store:
        assert store.inventory["MED-001"].quantity_on_hand == 95


def test_preview_invalid_fix_reports_errors(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    before = _broker_state(log_dir)
    preview = preview_oldest_dead_letter_replay(
        log_dir, db, GROUP, corrections={"quantity_sold": -5})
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
    preview = preview_oldest_dead_letter_replay(log_dir, db, GROUP)
    assert preview.valid is False
    assert preview.corrected_event["quantity_sold"] == -2


def test_preview_event_id_change_is_invalid(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    preview = preview_oldest_dead_letter_replay(
        log_dir, db, GROUP,
        corrections={"quantity_sold": 5, "event_id": "evt-other"})
    assert preview.valid is False
    assert any("event_id" in err for err in preview.validation_errors)
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0
        oldest = store.oldest_unreplayed_dead_letter(GROUP)
        assert oldest is not None and oldest.record_id == 1


def test_preview_skips_pending_letter(tmp_path):
    """Same selection as M20: a letter with a replay in flight is
    skipped, so the preview shows the next letter that still
    needs a replay."""
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1, corrections={"quantity_sold": 5})
    preview = preview_oldest_dead_letter_replay(
        log_dir, db, GROUP, corrections={"quantity_sold": 4})
    assert preview.dead_letter_id == 2
    assert preview.event_id == "evt-poison-2"


def test_preview_state_failure_is_payload_valid(tmp_path):
    """A state failure (sale for an unknown SKU) parses fine, so
    the preview is valid — it validates the payload, not the
    store state at consume time. The real replay still
    dead-letters again until the SKU exists."""
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _state_failure_db(log_dir, db)
    preview = preview_oldest_dead_letter_replay(log_dir, db, GROUP)
    assert preview.dead_letter_id == 1
    assert preview.valid is True
    replay_oldest_dead_letter(log_dir, db, GROUP)
    result = consume_once(log_dir, db, group=GROUP)
    assert result.dlq == 1
    assert result.dead_letter_ids == [2]


def test_preview_no_unreplayed_letter_raises(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    with SqliteStore(db):
        pass
    with pytest.raises(ValueError, match="no unreplayed dead letter"):
        preview_oldest_dead_letter_replay(log_dir, db, GROUP)
    _two_dead_lettered_db(log_dir, db)
    replay_oldest_dead_letter(log_dir, db, GROUP,
                              corrections={"quantity_sold": 5})
    replay_oldest_dead_letter(log_dir, db, GROUP,
                              corrections={"quantity_sold": 4})
    with pytest.raises(ValueError, match="no unreplayed dead letter"):
        preview_oldest_dead_letter_replay(log_dir, db, GROUP)


def test_preview_missing_broker_record_raises(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    # An empty log dir has no record at the letter's coordinates:
    # the preview cannot proceed and records nothing.
    with pytest.raises(ValueError, match="not in the broker log"):
        preview_oldest_dead_letter_replay(
            tmp_path / "empty-log", db, GROUP,
            corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0


def test_api_preview(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=str(db),
                                   stream_log_dir=str(log_dir)))
    # No letters yet: 404; group required and corrections must be
    # an object: 422.
    assert client.post("/dead-letters/replay-oldest/preview",
                       json={"group": GROUP}).status_code == 404
    assert client.post("/dead-letters/replay-oldest/preview",
                       json={}).status_code == 422
    assert client.post("/dead-letters/replay-oldest/preview",
                       json={"group": GROUP,
                             "corrections": [1]}).status_code == 422
    _two_dead_lettered_db(log_dir, db)
    # A still-invalid fix is a 200 preview with valid false.
    resp = client.post("/dead-letters/replay-oldest/preview",
                       json={"group": GROUP,
                             "corrections": {"quantity_sold": -5}})
    assert resp.status_code == 200
    body = resp.json()
    assert body["dry_run"] is True
    assert body["valid"] is False
    assert body["validation_errors"]
    assert body["dead_letter_id"] == 1
    # A good fix previews valid, and records nothing.
    resp = client.post("/dead-letters/replay-oldest/preview",
                       json={"group": GROUP,
                             "corrections": {"quantity_sold": 5}})
    assert resp.status_code == 200
    body = resp.json()
    assert body["valid"] is True
    assert body["corrected_event"]["quantity_sold"] == 5
    assert body["original_event"]["quantity_sold"] == -2
    assert client.get("/dead-letter-replays").json() == []
    # The real replay still acts on the previewed letter.
    resp = client.post("/dead-letters/replay-oldest",
                       json={"group": GROUP,
                             "corrections": {"quantity_sold": 5}})
    assert resp.status_code == 201
    assert resp.json()["dead_letter_id"] == body["dead_letter_id"]
    assert resp.json()["corrected_event"] == body["corrected_event"]


def test_api_preview_without_broker(tmp_path):
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=str(db)))
    assert client.post("/dead-letters/replay-oldest/preview",
                       json={"group": GROUP}).status_code == 503


def test_cli_dry_run(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    with SqliteStore(db):
        pass  # create the (empty) store file; the CLI errors on a missing DB
    # Nothing to preview yet: exit 2.
    assert cli_main(["dead-letter-replay-oldest", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--dry-run"]) == 2
    assert "no unreplayed dead letter" in capsys.readouterr().out
    _two_dead_lettered_db(log_dir, db)
    assert cli_main(["dead-letter-replay-oldest", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--corrections", '{"quantity_sold": 5}',
                     "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "Preview (dry run)" in out
    assert "dead letter #1" in out
    assert "validation: valid" in out
    assert "nothing published" in out
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0
    # An invalid fix previews with exit 0 and INVALID named.
    assert cli_main(["dead-letter-replay-oldest", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--corrections", '{"quantity_sold": -5}',
                     "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "validation: INVALID" in out
    # --json prints the preview as JSON.
    assert cli_main(["dead-letter-replay-oldest", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--corrections", '{"quantity_sold": 5}',
                     "--dry-run", "--json"]) == 0
    body = json.loads(capsys.readouterr().out)
    assert body["dry_run"] is True
    assert body["dead_letter_id"] == 1
    assert body["valid"] is True
    # The real replay still works on the same letter afterwards.
    assert cli_main(["dead-letter-replay-oldest", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--corrections", '{"quantity_sold": 5}']) == 0
    assert "replay #1" in capsys.readouterr().out
