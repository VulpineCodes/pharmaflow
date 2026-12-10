"""M24 — batch replay preview (dry run).

M23 added the no-judgment batch sweep, but the first time an
operator saw which letters it would replay was after those
letters were already back on the broker. M24 adds the dry
run: ``dead-letter-replay-batch --dry-run`` (and ``POST
/dead-letters/replay-batch/preview``) examines the same
unreplayed letters, in the same oldest-first order and under
the same limit, through the same preparation path as M23 —
then stops, publishing and recording nothing. A payload-valid
letter is reported as ``would_replay`` with the exact payload
a real batch would publish; a letter needing corrections, or
one that cannot be read back, is reported as ``would_skip``
with the same errors the real batch would carry. No schema
change.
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
    preview_batch_replay,
    replay_valid_dead_letters,
)
from tests.test_m19 import GROUP
from tests.test_m23 import _mixed_db, _stock_med009


def _broker_state(log_dir):
    broker = FileLogBroker(log_dir)
    ends = tuple(broker.end_offset(DEFAULT_TOPIC, p)
                 for p in range(broker.num_partitions))
    return broker.lag(GROUP, DEFAULT_TOPIC), ends


def test_preview_mixed_queue_publishes_and_records_nothing(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _mixed_db(log_dir, db)
    _stock_med009(log_dir, db)
    before = _broker_state(log_dir)
    preview = preview_batch_replay(log_dir, db, GROUP)
    assert preview.examined == 2
    assert preview.would_replay == 1 and preview.would_skip == 1
    would_replay, would_skip = preview.entries
    assert would_replay.dead_letter_id == 1
    assert would_replay.status == "would_replay"
    assert would_replay.corrected_event["event_id"] == "evt-unknown-sku"
    assert would_replay.corrected_event["sku"] == "MED-009"
    assert would_replay.errors == []
    assert would_skip.dead_letter_id == 2
    assert would_skip.status == "would_skip"
    assert would_skip.corrected_event is None
    assert any("quantity_sold" in err for err in would_skip.errors)
    # Nothing published, nothing recorded: broker state identical,
    # no replay rows, and both letters remain batch candidates.
    assert _broker_state(log_dir) == before
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0
        letters = store.unreplayed_dead_letters(GROUP)
        assert [letter.record_id for letter in letters] == [1, 2]
    # A second preview sees exactly the same queue.
    again = preview_batch_replay(log_dir, db, GROUP)
    assert again.to_dict() == preview.to_dict()


def test_preview_then_batch_publishes_previewed_payload(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _mixed_db(log_dir, db)
    _stock_med009(log_dir, db)
    preview = preview_batch_replay(log_dir, db, GROUP)
    result = replay_valid_dead_letters(log_dir, db, GROUP)
    assert result.examined == preview.examined
    assert result.replayed == preview.would_replay
    assert result.skipped == preview.would_skip
    # The real batch reports the same skip errors and publishes
    # exactly the previewed payload for the replayed letter.
    assert result.entries[1].errors == preview.entries[1].errors
    with SqliteStore(db) as store:
        replays = store.list_dead_letter_replays()
        assert len(replays) == 1
        assert replays[0].corrected_event == (
            preview.entries[0].corrected_event)
    consume = consume_once(log_dir, db, group=GROUP)
    assert consume.applied == 1
    with SqliteStore(db) as store:
        assert store.inventory["MED-009"].quantity_on_hand == 35


def test_preview_limit_caps_examined_oldest_first(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _mixed_db(log_dir, db)
    preview = preview_batch_replay(log_dir, db, GROUP, limit=1)
    assert preview.limit == 1
    assert preview.examined == 1
    assert preview.entries[0].dead_letter_id == 1
    assert preview.entries[0].status == "would_replay"
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0


def test_preview_empty_queue_is_empty_result(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    with SqliteStore(db):
        pass
    preview = preview_batch_replay(log_dir, db, GROUP)
    assert preview.examined == 0
    assert preview.would_replay == 0 and preview.would_skip == 0
    body = preview.to_dict()
    assert body["dry_run"] is True
    assert body["entries"] == []


def test_preview_unreadable_letter_would_skip_not_fatal(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _mixed_db(log_dir, db)
    # An empty log dir: neither letter can be read back. Both
    # would skip with the structural error; nothing raises.
    preview = preview_batch_replay(tmp_path / "empty-log", db, GROUP)
    assert preview.examined == 2
    assert preview.would_replay == 0 and preview.would_skip == 2
    assert all("not in the broker log" in e.errors[0]
               for e in preview.entries)
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0


def test_preview_limit_validation(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    with SqliteStore(db):
        pass
    with pytest.raises(ValueError, match="positive integer"):
        preview_batch_replay(log_dir, db, GROUP, limit=0)
    with pytest.raises(ValueError, match="positive integer"):
        preview_batch_replay(log_dir, db, GROUP, limit="5")
    # Above the cap it clamps instead of failing.
    preview = preview_batch_replay(log_dir, db, GROUP, limit=500)
    assert preview.limit == 100


def test_api_preview(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=str(db),
                                   stream_log_dir=str(log_dir)))
    # Empty queue: a 200 empty preview, not a 404.
    resp = client.post("/dead-letters/replay-batch/preview",
                       json={"group": GROUP})
    assert resp.status_code == 200
    assert resp.json()["examined"] == 0
    assert resp.json()["dry_run"] is True
    # Group required; limit must be a positive integer.
    assert client.post("/dead-letters/replay-batch/preview",
                       json={}).status_code == 422
    assert client.post("/dead-letters/replay-batch/preview",
                       json={"group": GROUP,
                             "limit": 0}).status_code == 422
    assert client.post("/dead-letters/replay-batch/preview",
                       json={"group": GROUP,
                             "limit": "5"}).status_code == 422
    _mixed_db(log_dir, db)
    resp = client.post("/dead-letters/replay-batch/preview",
                       json={"group": GROUP})
    assert resp.status_code == 200
    body = resp.json()
    assert body["examined"] == 2
    assert body["would_replay"] == 1 and body["would_skip"] == 1
    assert body["entries"][0]["status"] == "would_replay"
    assert body["entries"][0]["corrected_event"]["sku"] == "MED-009"
    assert body["entries"][1]["status"] == "would_skip"
    assert body["entries"][1]["errors"]
    # The preview recorded nothing; the real batch then
    # publishes exactly the previewed payload.
    assert client.get("/dead-letter-replays").json() == []
    resp = client.post("/dead-letters/replay-batch",
                       json={"group": GROUP})
    assert resp.status_code == 200
    replays = client.get("/dead-letter-replays").json()
    assert len(replays) == 1
    assert replays[0]["corrected_event"] == (
        body["entries"][0]["corrected_event"])


def test_api_preview_without_broker(tmp_path):
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=str(db)))
    assert client.post("/dead-letters/replay-batch/preview",
                       json={"group": GROUP}).status_code == 503


def test_cli_preview(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    with SqliteStore(db):
        pass
    assert cli_main(["dead-letter-replay-batch", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--dry-run"]) == 0
    assert "No unreplayed dead letters" in capsys.readouterr().out
    _mixed_db(log_dir, db)
    assert cli_main(["dead-letter-replay-batch", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "Would replay dead letter #1" in out
    assert "Would skip dead letter #2" in out
    assert "examined=2 would_replay=1 would_skip=1" in out
    assert "dry run: nothing published, nothing recorded" in out
    # --json prints the preview report as JSON, and the preview
    # still records nothing.
    assert cli_main(["dead-letter-replay-batch", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--dry-run", "--json"]) == 0
    body = json.loads(capsys.readouterr().out)
    assert body["dry_run"] is True
    assert body["examined"] == 2
    assert body["entries"][0]["status"] == "would_replay"
    with SqliteStore(db) as store:
        assert store.count_dead_letter_replays() == 0
    # A bad limit is exit 2.
    assert cli_main(["dead-letter-replay-batch", "--db", str(db),
                     "--log-dir", str(log_dir), "--group", GROUP,
                     "--dry-run", "--limit", "0"]) == 2
