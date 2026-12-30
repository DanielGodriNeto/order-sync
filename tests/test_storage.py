"""Tests for SQLite WAL EventStore persistence, concurrency, fencing, and recovery."""

import sqlite3
import threading

import pytest

from order_sync.config import Settings
from order_sync.storage import EventStore
from tests.conftest import FakeClock


def test_init_schema_enables_wal_mode(store: EventStore, settings: Settings) -> None:
    conn = sqlite3.connect(settings.db_path)
    try:
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
    finally:
        conn.close()
    assert str(mode).lower() == "wal"


def test_insert_get_and_duplicate_preserves_original_payload(store: EventStore) -> None:
    rec1, created1 = store.insert_event("evt-1", "ORD-1", '{"v":1}', "inv-evt-1")
    assert created1 is True
    assert rec1.status == "pending"
    assert rec1.attempts == 0

    rec2, created2 = store.insert_event("evt-1", "ORD-1", '{"v":2}', "inv-evt-1")
    assert created2 is False
    assert rec2.payload_json == '{"v":1}'

    fetched = store.get_event("evt-1")
    assert fetched is not None
    assert fetched.event_id == "evt-1"
    assert store.get_event("missing") is None


def test_different_events_can_share_order_idempotency_key(store: EventStore) -> None:
    rec1, created1 = store.insert_event("evt-1", "ORD-SHARED", '{"v":1}', "inv-ORD-SHARED")
    rec2, created2 = store.insert_event("evt-2", "ORD-SHARED", '{"v":1}', "inv-ORD-SHARED")

    assert created1 is True
    assert created2 is True
    assert rec1.idempotency_key == "inv-ORD-SHARED"
    assert rec2.idempotency_key == "inv-ORD-SHARED"
    assert rec1.event_id != rec2.event_id


def test_list_events_filter_and_pagination(store: EventStore, clock: FakeClock) -> None:
    store.insert_event("evt-1", "ORD-1", "{}", "inv-1")
    clock.advance(1.0)
    store.insert_event("evt-2", "ORD-2", "{}", "inv-2")
    clock.advance(1.0)
    store.insert_event("evt-3", "ORD-3", "{}", "inv-3")

    claimed = store.claim_next_event(lease_seconds=30.0)
    assert claimed is not None
    assert claimed.event_id == "evt-1"

    assert [e.event_id for e in store.list_events()] == ["evt-3", "evt-2", "evt-1"]
    assert [e.event_id for e in store.list_events(limit=2, offset=1)] == ["evt-2", "evt-1"]
    assert [e.event_id for e in store.list_events(status="processing")] == ["evt-1"]
    assert [e.event_id for e in store.list_events(status="pending")] == ["evt-3", "evt-2"]


def test_claim_respects_next_attempt_at_boundary(store: EventStore, clock: FakeClock) -> None:
    store.insert_event("evt-1", "ORD-1", "{}", "inv-1")
    claimed = store.claim_next_event(lease_seconds=30.0)
    assert claimed is not None

    due_at = clock() + 10.0
    assert store.schedule_retry("evt-1", claimed.lease_token, due_at, "temporary 503") is True

    clock.advance(9.0)
    assert store.claim_next_event(lease_seconds=30.0) is None

    clock.advance(1.0)
    reclaimed = store.claim_next_event(lease_seconds=30.0)
    assert reclaimed is not None
    assert reclaimed.event_id == "evt-1"
    assert reclaimed.attempts == 2


def test_concurrent_claim_yields_exactly_one_winner(store: EventStore) -> None:
    store.insert_event("evt-race", "ORD-RACE", "{}", "inv-race")
    barrier = threading.Barrier(2)
    results: list[str | None] = [None, None]

    def worker(idx: int) -> None:
        barrier.wait()
        claimed = store.claim_next_event(lease_seconds=30.0)
        results[idx] = claimed.event_id if claimed is not None else None

    t1 = threading.Thread(target=worker, args=(0,))
    t2 = threading.Thread(target=worker, args=(1,))
    t1.start()
    t2.start()
    t1.join(timeout=5.0)
    t2.join(timeout=5.0)

    winners = [r for r in results if r == "evt-race"]
    assert len(winners) == 1


def test_lease_fencing_blocks_stale_updates(store: EventStore) -> None:
    store.insert_event("evt-1", "ORD-1", "{}", "inv-1")
    claimed = store.claim_next_event(lease_seconds=30.0)
    assert claimed is not None

    stale_token = claimed.lease_token - 1
    assert store.mark_completed("evt-1", stale_token, "invoice-stale") is False
    assert store.schedule_retry("evt-1", stale_token, 0.0, "stale") is False
    assert store.mark_failed("evt-1", stale_token, "stale") is False

    current = store.get_event("evt-1")
    assert current is not None
    assert current.status == "processing"
    assert current.invoice_id is None


def test_recover_stuck_events_boundary_and_exhaustion(store: EventStore, clock: FakeClock) -> None:
    store.insert_event("evt-1", "ORD-1", "{}", "inv-1")
    claimed = store.claim_next_event(lease_seconds=30.0)
    assert claimed is not None

    clock.advance(29.0)
    assert store.recover_stuck_events(lease_seconds=30.0, max_attempts=3) == 0

    clock.advance(1.0)
    assert store.recover_stuck_events(lease_seconds=30.0, max_attempts=3) == 1

    recovered = store.get_event("evt-1")
    assert recovered is not None
    assert recovered.status == "pending"
    assert recovered.locked_at is None

    reclaimed = store.claim_next_event(lease_seconds=30.0)
    assert reclaimed is not None
    assert reclaimed.attempts == 2
    clock.advance(30.0)
    assert store.recover_stuck_events(lease_seconds=30.0, max_attempts=2) == 1
    exhausted = store.get_event("evt-1")
    assert exhausted is not None
    assert exhausted.status == "failed"


def test_reset_event_for_retry_resets_attempts_and_keeps_idempotency_key(
    store: EventStore,
) -> None:
    store.insert_event("evt-1", "ORD-1", "{}", "inv-keep-me")
    claimed = store.claim_next_event(lease_seconds=30.0)
    assert claimed is not None
    assert store.mark_failed("evt-1", claimed.lease_token, "HTTP 400") is True

    reset = store.reset_event_for_retry("evt-1")
    assert reset is not None
    assert reset.status == "pending"
    assert reset.attempts == 0
    assert reset.lease_token == claimed.lease_token
    assert reset.idempotency_key == "inv-keep-me"
    assert reset.last_error is None

    assert store.reset_event_for_retry("evt-1") is None


def test_lease_token_not_reused_after_manual_retry(
    store: EventStore,
    clock: FakeClock,
) -> None:
    store.insert_event("evt-1", "ORD-1", "{}", "inv-1")

    claim_a = store.claim_next_event(lease_seconds=30.0)
    assert claim_a is not None
    assert claim_a.attempts == 1
    assert claim_a.lease_token == 1

    clock.advance(30.0)
    assert store.recover_stuck_events(lease_seconds=30.0, max_attempts=3) == 1

    claim_b = store.claim_next_event(lease_seconds=30.0)
    assert claim_b is not None
    assert claim_b.attempts == 2
    assert claim_b.lease_token == 2
    assert store.mark_failed("evt-1", claim_b.lease_token, "HTTP 400") is True

    reset = store.reset_event_for_retry("evt-1")
    assert reset is not None
    assert reset.attempts == 0
    assert reset.lease_token == 2

    claim_c = store.claim_next_event(lease_seconds=30.0)
    assert claim_c is not None
    assert claim_c.attempts == 1
    assert claim_c.lease_token == 3

    # Stale worker A cannot overwrite worker C even though both had attempts == 1.
    assert store.mark_completed("evt-1", claim_a.lease_token, "INV-STALE") is False
    assert store.mark_completed("evt-1", claim_c.lease_token, "INV-FRESH") is True

    final = store.get_event("evt-1")
    assert final is not None
    assert final.status == "completed"
    assert final.invoice_id == "INV-FRESH"


def test_invalid_status_rejected_by_check_constraint(store: EventStore, settings: Settings) -> None:
    conn = sqlite3.connect(settings.db_path)
    try:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                """
                INSERT INTO events (
                    event_id, order_id, idempotency_key, payload_json, status,
                    attempts, next_attempt_at, created_at, updated_at
                ) VALUES ('e', 'o', 'k', '{}', 'invalid_status', 0, 0.0, 0.0, 0.0)
                """
            )
    finally:
        conn.close()
