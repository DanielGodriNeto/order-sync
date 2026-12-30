"""Tests for OrderWorker processing, retries, backoff, recovery, and fencing."""

import json
import sqlite3
import threading

import httpx

from order_sync.config import Settings
from order_sync.invoice_client import InvoiceClient
from order_sync.storage import EventStore
from order_sync.worker import OrderWorker, compute_backoff_seconds
from tests.conftest import FakeClock


def _insert_order(
    store: EventStore,
    event_id: str = "evt-1",
    order_id: str = "ORD-1001",
    payload_json: str | None = None,
) -> None:
    body = (
        payload_json
        if payload_json is not None
        else json.dumps(
            {
                "event_id": event_id,
                "order_id": order_id,
                "customer_email": "customer@example.test",
                "currency": "USD",
                "items": [
                    {
                        "sku": "SKU-001",
                        "description": "Fictional widget",
                        "quantity": 2,
                        "unit_price_cents": 1250,
                    }
                ],
            }
        )
    )
    store.insert_event(
        event_id=event_id,
        order_id=order_id,
        payload_json=body,
        idempotency_key=f"inv-{event_id}",
    )


def _make_client(
    handler: httpx.MockTransport,
    clock: FakeClock,
) -> InvoiceClient:
    return InvoiceClient(
        base_url="http://127.0.0.1:9999",
        api_key="test-key",
        timeout_seconds=5.0,
        transport=handler,
        clock=clock,
    )


def test_compute_backoff_caps_exponential_and_retry_after() -> None:
    assert compute_backoff_seconds(1, base_seconds=1.0, max_seconds=60.0) == 1.0
    assert compute_backoff_seconds(3, base_seconds=1.0, max_seconds=60.0) == 4.0
    assert compute_backoff_seconds(10, base_seconds=1.0, max_seconds=10.0) == 10.0
    assert compute_backoff_seconds(1, base_seconds=1.0, max_seconds=10.0, retry_after=25.0) == 25.0
    assert (
        compute_backoff_seconds(
            1,
            base_seconds=1.0,
            max_seconds=10.0,
            retry_after=99999.0,
            max_retry_after_seconds=3600.0,
        )
        == 3600.0
    )


def test_worker_processes_event_and_marks_completed(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    _insert_order(store)
    seen_keys: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_keys.append(request.headers["idempotency-key"])
        return httpx.Response(
            201,
            json={
                "invoice_id": "INV-100",
                "order_id": "ORD-1001",
                "total_cents": 2500,
                "status": "created",
            },
        )

    client = _make_client(httpx.MockTransport(handler), clock)
    worker = OrderWorker(store=store, client=client, settings=settings, clock=clock)

    assert worker.process_one() is True
    assert worker.process_one() is False
    client.close()

    record = store.get_event("evt-1")
    assert record is not None
    assert record.status == "completed"
    assert record.invoice_id == "INV-100"
    assert record.attempts == 1
    assert seen_keys == ["inv-evt-1"]


def test_worker_retries_temporary_error_until_max_attempts_then_fails(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    _insert_order(store)
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(503, headers={"Retry-After": "10"}, text="down")

    client = _make_client(httpx.MockTransport(handler), clock)
    worker = OrderWorker(store=store, client=client, settings=settings, clock=clock)

    assert worker.process_one() is True
    first = store.get_event("evt-1")
    assert first is not None
    assert first.status == "pending"
    assert first.attempts == 1
    assert first.next_attempt_at == clock() + 10.0

    assert worker.process_one() is False
    clock.advance(10.0)
    assert worker.process_one() is True
    second = store.get_event("evt-1")
    assert second is not None
    assert second.status == "pending"
    assert second.attempts == 2

    clock.advance(10.0)
    assert worker.process_one() is True
    third = store.get_event("evt-1")
    assert third is not None
    assert third.status == "failed"
    assert third.attempts == settings.max_attempts
    assert third.last_error is not None
    assert "max attempts reached" in third.last_error
    assert calls == 3
    client.close()


def test_worker_marks_permanent_error_failed_immediately(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    _insert_order(store, event_id="evt-bad", order_id="BAD-1")

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, text="invalid order id")

    client = _make_client(httpx.MockTransport(handler), clock)
    worker = OrderWorker(store=store, client=client, settings=settings, clock=clock)

    assert worker.process_one() is True
    client.close()

    record = store.get_event("evt-bad")
    assert record is not None
    assert record.status == "failed"
    assert record.attempts == 1
    assert record.last_error is not None
    assert "400" in record.last_error


def test_worker_recovers_stuck_events_and_fences_stale_lease(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    _insert_order(store, event_id="evt-stale", order_id="ORD-STALE")

    def handler(_request: httpx.Request) -> httpx.Response:
        # Simulate worker stalling past lease expiry so another worker reclaims the event.
        clock.advance(settings.lease_seconds + 1.0)
        assert store.recover_stuck_events(settings.lease_seconds, settings.max_attempts) == 1
        reclaimed = store.claim_next_event(settings.lease_seconds)
        assert reclaimed is not None
        assert reclaimed.attempts == 2
        assert reclaimed.lease_token == 2
        assert (
            store.mark_completed(
                "evt-stale",
                expected_lease_token=reclaimed.lease_token,
                invoice_id="INV-NEW",
            )
            is True
        )
        return httpx.Response(
            201,
            json={
                "invoice_id": "INV-OLD",
                "order_id": "ORD-STALE",
                "total_cents": 2500,
                "status": "created",
            },
        )

    client = _make_client(httpx.MockTransport(handler), clock)
    worker = OrderWorker(store=store, client=client, settings=settings, clock=clock)

    assert worker.process_one() is True
    client.close()

    final = store.get_event("evt-stale")
    assert final is not None
    assert final.status == "completed"
    assert final.invoice_id == "INV-NEW"
    assert final.attempts == 2


def test_worker_recover_stuck_marks_exhausted_event_failed(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    _insert_order(store, event_id="evt-exhausted")
    for _ in range(settings.max_attempts):
        claimed = store.claim_next_event(settings.lease_seconds)
        assert claimed is not None
        if claimed.attempts < settings.max_attempts:
            store.schedule_retry("evt-exhausted", claimed.lease_token, clock(), "transient")

    clock.advance(settings.lease_seconds)
    client = _make_client(httpx.MockTransport(lambda _r: httpx.Response(500)), clock)
    worker = OrderWorker(store=store, client=client, settings=settings, clock=clock)

    assert worker.recover_stuck() == 1
    client.close()

    record = store.get_event("evt-exhausted")
    assert record is not None
    assert record.status == "failed"


def test_worker_marks_corrupted_payload_failed_without_crashing(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    _insert_order(store, event_id="evt-corrupt", payload_json="{not-valid-json")
    client = _make_client(httpx.MockTransport(lambda _r: httpx.Response(201)), clock)
    worker = OrderWorker(store=store, client=client, settings=settings, clock=clock)

    assert worker.process_one() is True
    client.close()

    record = store.get_event("evt-corrupt")
    assert record is not None
    assert record.status == "failed"
    assert record.last_error == "invalid stored order payload"


def test_worker_run_forever_stops_promptly(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    stop_event = threading.Event()
    client = _make_client(httpx.MockTransport(lambda _r: httpx.Response(201)), clock)
    worker = OrderWorker(store=store, client=client, settings=settings, clock=clock)

    thread = threading.Thread(target=worker.run_forever, args=(stop_event,), daemon=True)
    thread.start()
    stop_event.set()
    thread.join(timeout=2.0)
    client.close()

    assert not thread.is_alive()


def test_worker_run_forever_survives_unexpected_exception(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    stop_event = threading.Event()
    calls = 0

    def flaky_process() -> bool:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise sqlite3.OperationalError("database is locked")
        stop_event.set()
        return False

    client = _make_client(httpx.MockTransport(lambda _r: httpx.Response(201)), clock)
    worker = OrderWorker(
        store=store,
        client=client,
        settings=settings,
        clock=clock,
        sleep=lambda _s: None,
    )
    worker.process_one = flaky_process  # type: ignore[method-assign]

    thread = threading.Thread(target=worker.run_forever, args=(stop_event,), daemon=True)
    thread.start()
    thread.join(timeout=2.0)
    client.close()

    assert not thread.is_alive()
    assert calls == 2


def test_worker_run_forever_retries_recovery_immediately_after_startup_failure(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    stop_event = threading.Event()
    recovery_calls = 0

    def flaky_recover() -> int:
        nonlocal recovery_calls
        recovery_calls += 1
        if recovery_calls == 1:
            raise sqlite3.OperationalError("database is locked")
        stop_event.set()
        return 0

    client = _make_client(httpx.MockTransport(lambda _r: httpx.Response(201)), clock)
    worker = OrderWorker(
        store=store,
        client=client,
        settings=settings,
        clock=clock,
        sleep=lambda _s: None,
    )
    worker.recover_stuck = flaky_recover  # type: ignore[method-assign]

    thread = threading.Thread(target=worker.run_forever, args=(stop_event,), daemon=True)
    thread.start()
    thread.join(timeout=2.0)
    client.close()

    assert not thread.is_alive()
    assert recovery_calls == 2
