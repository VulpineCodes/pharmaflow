"""M19 — dead-letter queue aging.

M18 gave the aggregate counts per group, but an operator still
could not see *how long* the oldest unfixed poison event has
been waiting — a queue with one stale letter looks the same as
a queue with one fresh one. M19 adds queue aging to the same
summary rows: ``oldest_unresolved_at`` (the ``recorded_at`` of
the group's oldest recorded dead letter still awaiting a fix)
and ``oldest_unresolved_age_seconds`` (whole seconds from that
timestamp to now). "Unresolved" means ``not_replayed`` or
``pending`` — a ``dead_lettered`` letter does not count, because
its replay failed again and the new dead letter that failure
produced is the unresolved one. A group with no unresolved
letter carries both fields as null, and serves no age gauge.

No schema change: the aging is derived at read time from the
M12/M13/M14 tables (schema v6) by a second aggregate query
over the same classification the M18 counts and the M17
listing use, so the three views can never disagree. The
summary accepts an optional ``now`` so tests can pin the
clock; the API and CLI use the real current time.
"""
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient

from api.app import create_app
from pharmaflow import SqliteStore
from pharmaflow.__main__ import main as cli_main
from pharmaflow.observability import (
    render_dead_letter_queue_summary_prometheus,
)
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
OUTCOMES = ("not_replayed", "pending", "applied", "duplicate",
            "dead_lettered")

T0 = "2026-11-10T12:00:00+00:00"
T1 = "2026-11-10T13:00:00+00:00"
NOW = datetime(2026, 11, 10, 14, 0, 0, tzinfo=timezone.utc)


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


def _stock_med002(log_dir: Path, db: Path) -> None:
    """Stock MED-002 so a replayed MED-002 sale can apply: the
    poison sale for MED-002 is a parse failure, but the SKU was
    never stocked, so replaying it without stocking first would
    dead-letter it again as a state failure instead of applying."""
    producer = EventProducer(FileLogBroker(log_dir))
    producer.publish(StockReceived(event_id="evt-med002", sku="MED-002",
                                   product_name="Vitamin C 1000mg 60 tabs",
                                   quantity=50, reorder_point=10,
                                   unit_cost=2.00))
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1 and result.dlq == 0


def _pin_recorded_at(db: Path, record_id: int, iso: str) -> None:
    """Pin a dead letter's recorded_at to a known timestamp, so
    the age is deterministic: the store stamps real time on
    record, and there is no API to set it."""
    conn = sqlite3.connect(db)
    try:
        conn.execute("UPDATE dead_letters SET recorded_at = ? "
                     "WHERE id = ?", (iso, record_id))
        conn.commit()
    finally:
        conn.close()


def _expected_row(counts: dict[str, int], oldest_at, age) -> dict:
    """Full per-group row: every bucket present, zeros included,
    plus the M19 aging fields."""
    row = {"total": 0, **{o: 0 for o in OUTCOMES},
           "oldest_unresolved_at": oldest_at,
           "oldest_unresolved_age_seconds": age}
    for outcome, n in counts.items():
        row[outcome] = n
        row["total"] += n
    return row


def test_summary_empty_store(tmp_path):
    db = tmp_path / "pharma.db"
    with SqliteStore(db) as store:
        assert store.dead_letter_queue_summary(now=NOW) == {}
    assert render_dead_letter_queue_summary_prometheus({}) == ""


def test_oldest_unresolved_is_earliest_not_replayed(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    _pin_recorded_at(db, 1, T0)
    _pin_recorded_at(db, 2, T1)
    with SqliteStore(db) as store:
        assert store.dead_letter_queue_summary(now=NOW) == {
            GROUP: _expected_row({"not_replayed": 2}, T0, 7200)}
        assert store.dead_letter_queue_summary(group=GROUP,
                                               now=NOW) == {
            GROUP: _expected_row({"not_replayed": 2}, T0, 7200)}
        assert store.dead_letter_queue_summary(group="no-such-group",
                                               now=NOW) == {}


def test_pending_letter_is_unresolved(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    _pin_recorded_at(db, 1, T0)
    _pin_recorded_at(db, 2, T1)
    with SqliteStore(db) as store:
        # Letter #1 is pending (replayed, not consumed); it is
        # still the oldest unresolved letter.
        assert store.dead_letter_queue_summary(now=NOW) == {
            GROUP: _expected_row({"not_replayed": 1, "pending": 1},
                                 T0, 7200)}


def test_applied_letter_no_longer_unresolved(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    consume_once(log_dir, db, group=GROUP)
    _pin_recorded_at(db, 1, T0)
    _pin_recorded_at(db, 2, T1)
    with SqliteStore(db) as store:
        # Letter #1 applied; the oldest unresolved is now #2.
        assert store.dead_letter_queue_summary(now=NOW) == {
            GROUP: _expected_row({"not_replayed": 1, "applied": 1},
                                 T1, 3600)}
    _stock_med002(log_dir, db)
    replay_dead_letter(log_dir, db, 2,
                       corrections={"quantity_sold": 4})
    consume_once(log_dir, db, group=GROUP)
    with SqliteStore(db) as store:
        # Nothing unresolved: both aging fields are null.
        assert store.dead_letter_queue_summary(now=NOW) == {
            GROUP: _expected_row({"applied": 2}, None, None)}


def test_dead_lettered_again_original_resolved(tmp_path):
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
        # the unresolved letter is the new row #2, not #1, even
        # though #1 is older.
        assert store.dead_letter_queue_summary(now=NOW) == {
            GROUP: _expected_row({"dead_lettered": 1,
                                  "not_replayed": 1}, T1, 3600)}


def test_double_replay_newer_outcome_decides(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    producer = EventProducer(FileLogBroker(log_dir))
    _seed_stock_plus_poison_sale(producer)
    result = consume_once(log_dir, db, group=GROUP)
    assert result.dead_letter_ids == [1]
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    consume_once(log_dir, db, group=GROUP)
    _pin_recorded_at(db, 1, T0)
    with SqliteStore(db) as store:
        # The newer replay was the duplicate; the letter is
        # resolved either way, so no aging fields are set.
        assert store.dead_letter_queue_summary(now=NOW) == {
            GROUP: _expected_row({"duplicate": 1}, None, None)}


def test_two_groups_scoped_independently(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    result = consume_once(log_dir, db, group=OTHER_GROUP)
    assert result.applied == 0 and result.duplicates == 1
    assert result.dlq == 2
    # First group's letters #1/#2, second group's #3/#4; pin so
    # each group's oldest is its own earlier letter.
    _pin_recorded_at(db, 1, T0)
    _pin_recorded_at(db, 2, T1)
    _pin_recorded_at(db, 3, T1)
    _pin_recorded_at(db, 4, T0)
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    consume_once(log_dir, db, group=GROUP)
    with SqliteStore(db) as store:
        assert store.dead_letter_queue_summary(now=NOW) == {
            GROUP: _expected_row({"not_replayed": 1, "applied": 1},
                                 T1, 3600),
            OTHER_GROUP: _expected_row({"not_replayed": 2}, T0, 7200)}
        assert store.dead_letter_queue_summary(group=OTHER_GROUP,
                                               now=NOW) == {
            OTHER_GROUP: _expected_row({"not_replayed": 2}, T0, 7200)}


def test_future_recorded_at_reads_zero_age(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    _pin_recorded_at(db, 1, "2026-11-10T15:00:00+00:00")
    _pin_recorded_at(db, 2, "2026-11-10T16:00:00+00:00")
    with SqliteStore(db) as store:
        # Both letters are recorded "in the future" relative to
        # the pinned now; the oldest is #1 and its age is 0,
        # never negative.
        row = store.dead_letter_queue_summary(now=NOW)[GROUP]
        assert row["oldest_unresolved_at"] == "2026-11-10T15:00:00+00:00"
        assert row["oldest_unresolved_age_seconds"] == 0


def test_aging_matches_listing_derivation(tmp_path):
    """Cross-check: the summary's oldest unresolved letter is the
    oldest letter the M17 listing classifies not_replayed or
    pending, so the two views cannot disagree."""
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    consume_once(log_dir, db, group=GROUP)
    replay_dead_letter(log_dir, db, 2,
                       corrections={"quantity_sold": 4})
    _pin_recorded_at(db, 1, T0)
    _pin_recorded_at(db, 2, T1)
    with SqliteStore(db) as store:
        letters = store.list_dead_letters()
        pairs = store.latest_replay_outcomes_for_dead_letters(letters)
        unresolved = [letter for letter in letters
                      if pairs[letter.record_id][0] is None
                      or pairs[letter.record_id][1] is None]
        assert [letter.record_id for letter in unresolved] == [2]
        row = store.dead_letter_queue_summary(now=NOW)[GROUP]
        assert row["oldest_unresolved_at"] == T1
        assert row["oldest_unresolved_age_seconds"] == 3600
        assert row["not_replayed"] == 0 and row["pending"] == 1
        assert row["applied"] == 1


def test_prometheus_age_gauge(tmp_path):
    summary = {GROUP: _expected_row({"not_replayed": 1, "applied": 1},
                                    T0, 7200)}
    text = render_dead_letter_queue_summary_prometheus(summary)
    assert (f'pharmaflow_dead_letter_oldest_unresolved_age_seconds{{group="{GROUP}"}} 7200') in text
    # A group with no unresolved letter serves no age gauge,
    # while its count gauges still render.
    summary = {GROUP: _expected_row({"applied": 2}, None, None)}
    text = render_dead_letter_queue_summary_prometheus(summary)
    assert "pharmaflow_dead_letter_oldest_unresolved_age_seconds" not in text
    assert (f'pharmaflow_dead_letters_by_outcome_total{{group="{GROUP}",'
            f'outcome="applied"}} 2') in text
    # An M18-shaped row (no aging keys) still renders its counts.
    text = render_dead_letter_queue_summary_prometheus(
        {GROUP: {"total": 1, **{o: 0 for o in OUTCOMES},
                 "not_replayed": 1}})
    assert "pharmaflow_dead_letter_oldest_unresolved_age_seconds" not in text
    assert "pharmaflow_dead_letters_by_outcome_total" in text


def test_api_summary_carries_aging(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=str(db)))
    assert client.get("/dead-letter-summary").json() == []
    _two_dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    consume_once(log_dir, db, group=GROUP)
    rows = client.get("/dead-letter-summary").json()
    assert len(rows) == 1
    row = rows[0]
    assert row["total"] == 2 and row["not_replayed"] == 1
    assert row["applied"] == 1
    with SqliteStore(db) as store:
        # The listing is newest-first, so [0] is letter #2, the
        # oldest unresolved letter.
        oldest = store.list_dead_letters(group=GROUP)[0].recorded_at
    # The oldest unresolved letter is #2; its recorded_at is the
    # row's oldest_unresolved_at, and the age is a whole number
    # of seconds from then to now.
    assert row["oldest_unresolved_at"] == oldest
    assert isinstance(row["oldest_unresolved_age_seconds"], int)
    assert row["oldest_unresolved_age_seconds"] >= 0
    # /metrics carries the age gauge while a letter is unresolved.
    assert "pharmaflow_dead_letter_oldest_unresolved_age_seconds" in (
        client.get("/metrics").text)
    # Apply the last letter: both aging fields go null.
    _stock_med002(log_dir, db)
    replay_dead_letter(log_dir, db, 2,
                       corrections={"quantity_sold": 4})
    consume_once(log_dir, db, group=GROUP)
    row = client.get("/dead-letter-summary").json()[0]
    assert row["applied"] == 2
    assert row["oldest_unresolved_at"] is None
    assert row["oldest_unresolved_age_seconds"] is None
    assert "pharmaflow_dead_letter_oldest_unresolved_age_seconds" not in (
        client.get("/metrics").text)


def test_cli_summary_shows_oldest(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    with SqliteStore(db):
        pass  # create the (empty) store file; the CLI errors on a missing DB
    _two_dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    consume_once(log_dir, db, group=GROUP)
    assert cli_main(["dead-letter-summary", "--db", str(db)]) == 0
    out = capsys.readouterr().out.strip()
    assert out.startswith(f"group={GROUP} total=2 not_replayed=1 pending=0 "
                          f"applied=1 duplicate=0 dead_lettered=0 ")
    assert "oldest_unresolved=20" in out and "s ago)" in out
    assert cli_main(["dead-letter-summary", "--db", str(db),
                     "--json"]) == 0
    rows = json.loads(capsys.readouterr().out)
    assert len(rows) == 1
    assert rows[0]["oldest_unresolved_at"] is not None
    assert isinstance(rows[0]["oldest_unresolved_age_seconds"], int)
    # Apply the last letter: the human line reads none.
    _stock_med002(log_dir, db)
    replay_dead_letter(log_dir, db, 2,
                       corrections={"quantity_sold": 4})
    consume_once(log_dir, db, group=GROUP)
    assert cli_main(["dead-letter-summary", "--db", str(db)]) == 0
    out = capsys.readouterr().out.strip()
    assert out.endswith("oldest_unresolved=none")
