"""M18 — dead-letter queue summary.

M17 made the dead-letter listing say whether each letter's fix
worked, but an operator wanting "how many letters are still
awaiting a fix, per group" still had to count the listing rows
themselves. M18 adds the aggregate view: ``SqliteStore.
dead_letter_queue_summary`` counts recorded dead letters per
consumer group in each replay-outcome bucket (``total`` plus
``not_replayed`` / ``pending`` / ``applied`` / ``duplicate`` /
``dead_lettered``), served by ``GET /dead-letter-summary``
(optional ``?group=``), the ``dead-letter-summary`` CLI, and a
``pharmaflow_dead_letters_by_outcome_total`` gauge on
``/metrics`` (zeros included, so an empty bucket is a fact, not
missing data).

No schema change: the counts are derived at read time from the
M12/M13/M14 tables (schema v6) in a single query, using the same
classification the M17 listing uses — each letter's latest replay
for its own group, and that replay's latest outcome for its group
— so the summary and the listing can never disagree. A dead
letter replayed twice maps to the newer replay and its outcome;
an outcome recorded for a different group never leaks into a
letter's bucket (the same scoping rule as M15/M16/M17).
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


def _expected_group(counts: dict[str, int]) -> dict[str, int]:
    """Full per-group row: every bucket present, zeros included."""
    row = {"total": 0, **{o: 0 for o in OUTCOMES}}
    for outcome, n in counts.items():
        row[outcome] = n
        row["total"] += n
    return row


def _counts_only(row: dict) -> dict[str, int]:
    """The count fields of a summary row, without the M19 aging
    fields (whose values depend on the wall clock at record time,
    so exact-dict assertions cannot pin them here — M19 tests
    cover the aging fields with a pinned clock)."""
    return {k: row[k] for k in ("total", *OUTCOMES)}


def test_summary_empty_store(tmp_path):
    db = tmp_path / "pharma.db"
    with SqliteStore(db) as store:
        assert store.dead_letter_queue_summary() == {}
        assert store.dead_letter_queue_summary(group=GROUP) == {}
    assert render_dead_letter_queue_summary_prometheus({}) == ""


def test_unreplayed_letters_all_not_replayed(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    with SqliteStore(db) as store:
        assert _counts_only(store.dead_letter_queue_summary()[GROUP]) == \
            _expected_group({"not_replayed": 2})
        assert _counts_only(store.dead_letter_queue_summary(group=GROUP)[GROUP]) == \
            _expected_group({"not_replayed": 2})
        assert store.dead_letter_queue_summary(group="no-such-group") == {}


def test_replayed_pending_then_applied(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    with SqliteStore(db) as store:
        assert _counts_only(store.dead_letter_queue_summary()[GROUP]) == \
            _expected_group({"not_replayed": 1, "pending": 1})
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1
    with SqliteStore(db) as store:
        assert _counts_only(store.dead_letter_queue_summary()[GROUP]) == \
            _expected_group({"not_replayed": 1, "applied": 1})


def test_double_replay_maps_to_newer_outcome(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    result = consume_once(log_dir, db, group=GROUP)
    assert result.applied == 1 and result.duplicates == 1
    with SqliteStore(db) as store:
        # The letter's *newer* replay was the duplicate, so the
        # summary reads duplicate, not applied.
        assert _counts_only(store.dead_letter_queue_summary()[GROUP]) == \
            _expected_group({"duplicate": 1})


def test_dead_lettered_again_counts_new_letter(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _state_failure_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1)  # unchanged: still unknown SKU
    result = consume_once(log_dir, db, group=GROUP)
    assert result.dlq == 1
    assert result.dead_letter_ids == [2]
    with SqliteStore(db) as store:
        assert _counts_only(store.dead_letter_queue_summary()[GROUP]) == \
            _expected_group({"dead_lettered": 1, "not_replayed": 1})


def test_summary_matches_listing_derivation(tmp_path):
    """Cross-check: the summary counts equal the buckets the M17
    listing assigns to the same rows, so the two views cannot
    disagree."""
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    consume_once(log_dir, db, group=GROUP)
    replay_dead_letter(log_dir, db, 2,
                       corrections={"quantity_sold": 4})
    with SqliteStore(db) as store:
        letters = store.list_dead_letters()
        pairs = store.latest_replay_outcomes_for_dead_letters(letters)

        def _bucket(pair):
            replay, outcome = pair
            if replay is None:
                return "not_replayed"
            if outcome is None:
                return "pending"
            return outcome.outcome

        expected: dict[str, int] = {o: 0 for o in OUTCOMES}
        for letter in letters:
            expected[_bucket(pairs[letter.record_id])] += 1
        assert _counts_only(store.dead_letter_queue_summary()[GROUP]) == \
            _expected_group(expected)
        # The mix is one applied, one pending.
        assert expected == {"not_replayed": 0, "pending": 1,
                            "applied": 1, "duplicate": 0,
                            "dead_lettered": 0}


def test_two_groups_scoped_independently(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    _two_dead_lettered_db(log_dir, db)
    # The second group re-reads the same events: valid ones are
    # duplicates, poison ones are re-dead-lettered under its name.
    result = consume_once(log_dir, db, group=OTHER_GROUP)
    assert result.applied == 0 and result.duplicates == 1
    assert result.dlq == 2
    # Replay only the first group's letter #1; the second group's
    # copies stay not_replayed.
    replay_dead_letter(log_dir, db, 1,
                       corrections={"quantity_sold": 5})
    consume_once(log_dir, db, group=GROUP)
    with SqliteStore(db) as store:
        summary = store.dead_letter_queue_summary()
        assert _counts_only(summary[GROUP]) == \
            _expected_group({"not_replayed": 1, "applied": 1})
        assert _counts_only(summary[OTHER_GROUP]) == \
            _expected_group({"not_replayed": 2})
        assert _counts_only(
            store.dead_letter_queue_summary(group=OTHER_GROUP)[OTHER_GROUP]
        ) == _expected_group({"not_replayed": 2})


def test_prometheus_render_includes_zeros(tmp_path):
    summary = {GROUP: _expected_group({"not_replayed": 1, "applied": 1})}
    text = render_dead_letter_queue_summary_prometheus(summary)
    for outcome, n in (("not_replayed", 1), ("pending", 0),
                       ("applied", 1), ("duplicate", 0),
                       ("dead_lettered", 0)):
        assert (f'pharmaflow_dead_letters_by_outcome_total{{group="{GROUP}",'
                f'outcome="{outcome}"}} {n}') in text


def test_api_summary_and_group_filter(tmp_path):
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
    assert _counts_only(rows[0]) == _expected_group(
        {"not_replayed": 1, "applied": 1})
    # M19: the aging fields ride along on the same row.
    assert rows[0]["oldest_unresolved_at"] is not None
    assert rows[0]["oldest_unresolved_age_seconds"] is not None
    assert client.get("/dead-letter-summary",
                      params={"group": GROUP}).json()[0]["total"] == 2
    assert client.get("/dead-letter-summary",
                      params={"group": "no-such-group"}).json() == []
    # A second app instance on the same DB serves the same summary.
    assert TestClient(create_app(db_path=str(db))).get(
        "/dead-letter-summary").json()[0]["applied"] == 1


def test_api_metrics_carries_summary_gauge(tmp_path):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    client = TestClient(create_app(db_path=str(db)))
    assert "pharmaflow_dead_letters_by_outcome_total" not in (
        client.get("/metrics").text)
    _dead_lettered_db(log_dir, db)
    text = client.get("/metrics").text
    assert (f'pharmaflow_dead_letters_by_outcome_total{{group="{GROUP}",'
            f'outcome="not_replayed"}} 1') in text
    assert (f'pharmaflow_dead_letters_by_outcome_total{{group="{GROUP}",'
            f'outcome="pending"}} 0') in text


def test_cli_summary(tmp_path, capsys):
    log_dir = tmp_path / "log"
    db = tmp_path / "pharma.db"
    with SqliteStore(db):
        pass  # create the (empty) store file; the CLI errors on a missing DB
    assert cli_main(["dead-letter-summary", "--db", str(db)]) == 0
    assert capsys.readouterr().out.strip() == "No dead letters recorded."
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
    assert _counts_only(rows[0]) == _expected_group(
        {"not_replayed": 1, "applied": 1})
    assert rows[0]["oldest_unresolved_at"] is not None
    assert rows[0]["oldest_unresolved_age_seconds"] is not None
    assert cli_main(["dead-letter-summary", "--db", str(db),
                     "--group", "no-such-group"]) == 0
    assert capsys.readouterr().out.strip() == "No dead letters recorded."
