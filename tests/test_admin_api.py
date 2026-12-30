"""Tests for authenticated admin endpoints (GET /events, POST /events/{id}/retry)."""

import json

import httpx
from fastapi.testclient import TestClient

from order_sync.app import create_app
from order_sync.config import Settings
from order_sync.invoice_client import InvoiceClient
from order_sync.storage import EventStore
from order_sync.worker import OrderWorker
from tests.conftest import FakeClock


def _insert_event(
    store: EventStore,
    event_id: str,
    order_id: str = "ORD-1001",
) -> None:
    payload = json.dumps(
        {
            "event_id": event_id,
            "order_id": order_id,
            "customer_email": "buyer@example.test",
            "currency": "USD",
            "items": [
                {
                    "sku": "SKU-1",
                    "description": "Fictional item",
                    "quantity": 1,
                    "unit_price_cents": 1000,
                }
            ],
        }
    )
    store.insert_event(
        event_id=event_id,
        order_id=order_id,
        payload_json=payload,
        idempotency_key=f"inv-{event_id}",
    )


def _auth_headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def test_admin_endpoints_reject_missing_or_invalid_token(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    app = create_app(settings=settings, store=store, start_worker=False, clock=clock)
    non_ascii_headers = [(b"authorization", "Bearer \u00e9".encode("latin-1"))]
    with TestClient(app) as client:
        assert client.get("/events").status_code == 401
        assert client.get("/events", headers=_auth_headers("wrong-token")).status_code == 401
        assert client.get("/events", headers=non_ascii_headers).status_code == 401
        assert client.post("/events/evt-1/retry").status_code == 401
        assert (
            client.post("/events/evt-1/retry", headers=_auth_headers("wrong-token")).status_code
            == 401
        )
        assert client.post("/events/evt-1/retry", headers=non_ascii_headers).status_code == 401


def test_list_events_supports_status_filter_and_pagination(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    _insert_event(store, "evt-done")
    clock.advance(1.0)
    _insert_event(store, "evt-pending")
    claimed = store.claim_next_event(settings.lease_seconds)
    assert claimed is not None
    assert claimed.event_id == "evt-done"
    assert store.mark_completed(claimed.event_id, claimed.lease_token, "INV-1") is True

    app = create_app(settings=settings, store=store, start_worker=False, clock=clock)
    headers = _auth_headers(settings.admin_token)
    with TestClient(app) as client:
        all_resp = client.get("/events", headers=headers)
        assert all_resp.status_code == 200
        assert all_resp.json()["count"] == 2

        completed_resp = client.get("/events?status=completed", headers=headers)
        assert completed_resp.status_code == 200
        completed_data = completed_resp.json()
        assert completed_data["count"] == 1
        assert completed_data["events"][0]["event_id"] == "evt-done"

        paged_resp = client.get("/events?limit=1&offset=1", headers=headers)
        assert paged_resp.status_code == 200
        assert paged_resp.json()["count"] == 1
        assert paged_resp.json()["events"][0]["event_id"] == "evt-done"


def test_retry_event_requeues_failed_preserves_key_and_resets_budget(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    _insert_event(store, "evt-failed")
    for _ in range(settings.max_attempts):
        claimed = store.claim_next_event(settings.lease_seconds)
        assert claimed is not None
        if claimed.attempts < settings.max_attempts:
            assert store.schedule_retry("evt-failed", claimed.lease_token, clock(), "temp") is True
        else:
            assert (
                store.mark_failed("evt-failed", claimed.lease_token, "max attempts reached") is True
            )

    before = store.get_event("evt-failed")
    assert before is not None
    assert before.status == "failed"
    original_key = before.idempotency_key

    app = create_app(settings=settings, store=store, start_worker=False, clock=clock)
    headers = _auth_headers(settings.admin_token)
    with TestClient(app) as client:
        retry_resp = client.post("/events/evt-failed/retry", headers=headers)
        assert retry_resp.status_code == 200
        assert retry_resp.json() == {"event_id": "evt-failed", "status": "pending"}

    after = store.get_event("evt-failed")
    assert after is not None
    assert after.status == "pending"
    assert after.attempts == 0
    assert after.last_error is None
    assert after.idempotency_key == original_key

    # Retried event gets a full retry budget on subsequent transient errors.
    def always_503(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="still down")

    inv_client = InvoiceClient(
        base_url="http://127.0.0.1:9999",
        api_key="test-key",
        timeout_seconds=5.0,
        transport=httpx.MockTransport(always_503),
        clock=clock,
    )
    worker = OrderWorker(store=store, client=inv_client, settings=settings, clock=clock)
    assert worker.process_one() is True
    first_retry = store.get_event("evt-failed")
    assert first_retry is not None
    assert first_retry.status == "pending"
    assert first_retry.attempts == 1
    inv_client.close()


def test_retry_event_returns_404_for_unknown_and_409_for_non_failed(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    _insert_event(store, "evt-done")
    _insert_event(store, "evt-pending")
    claimed = store.claim_next_event(settings.lease_seconds)
    assert claimed is not None
    assert claimed.event_id == "evt-done"
    assert store.mark_completed(claimed.event_id, claimed.lease_token, "INV-99") is True

    app = create_app(settings=settings, store=store, start_worker=False, clock=clock)
    headers = _auth_headers(settings.admin_token)
    with TestClient(app) as client:
        assert client.post("/events/does-not-exist/retry", headers=headers).status_code == 404
        assert client.post("/events/evt-done/retry", headers=headers).status_code == 409
        assert client.post("/events/evt-pending/retry", headers=headers).status_code == 409
