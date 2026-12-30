"""Tests for GET /health and POST /webhooks/orders FastAPI endpoints."""

import json
import logging
from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from order_sync.app import create_app
from order_sync.config import Settings
from order_sync.security import compute_signature
from order_sync.storage import EventStore
from tests.conftest import FakeClock


def _sample_payload(event_id: str = "evt-1", order_id: str = "ORD-1001") -> bytes:
    body = {
        "event_id": event_id,
        "order_id": order_id,
        "customer_email": "customer@example.test",
        "currency": "usd",
        "items": [
            {
                "sku": "SKU-001",
                "description": "Fictional widget",
                "quantity": 2,
                "unit_price_cents": 1250,
            }
        ],
    }
    return json.dumps(body).encode("utf-8")


def _signed_headers(secret: str, timestamp: int, raw_body: bytes) -> dict[str, str]:
    return {
        "Content-Type": "application/json",
        "X-Order-Timestamp": str(timestamp),
        "X-Order-Signature": compute_signature(secret, timestamp, raw_body),
    }


def test_health_endpoint_requires_no_auth(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    app = create_app(settings=settings, store=store, clock=clock)
    client = TestClient(app)

    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_webhook_accepts_valid_signed_order_and_handles_duplicate(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    app = create_app(settings=settings, store=store, clock=clock)
    client = TestClient(app)
    raw_body = _sample_payload()
    headers = _signed_headers(settings.webhook_secret, int(clock()), raw_body)

    with caplog.at_level(logging.INFO):
        first = client.post("/webhooks/orders", content=raw_body, headers=headers)
        second = client.post("/webhooks/orders", content=raw_body, headers=headers)

    assert first.status_code == 202
    assert first.json() == {
        "event_id": "evt-1",
        "order_id": "ORD-1001",
        "status": "pending",
        "duplicate": False,
    }
    assert second.status_code == 202
    assert second.json()["duplicate"] is True

    stored = store.get_event("evt-1")
    assert stored is not None
    assert stored.idempotency_key == "inv-ORD-1001"

    log_output = caplog.text
    assert settings.webhook_secret not in log_output
    assert "customer@example.test" not in log_output
    assert headers["X-Order-Signature"] not in log_output


def test_webhook_accepts_body_at_exact_size_limit(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    raw_body = _sample_payload()
    tight_settings = Settings(
        webhook_secret="test-webhook-secret",
        admin_token="test-admin-token",
        invoice_api_url="http://127.0.0.1:9999",
        invoice_api_key="test-invoice-api-key",
        db_path=settings.db_path,
        max_body_bytes=len(raw_body),
    )
    app = create_app(settings=tight_settings, store=store, clock=clock)
    client = TestClient(app)
    headers = _signed_headers(tight_settings.webhook_secret, int(clock()), raw_body)

    response = client.post("/webhooks/orders", content=raw_body, headers=headers)
    assert response.status_code == 202


def test_webhook_rejects_bad_signature_and_stale_timestamp(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    app = create_app(settings=settings, store=store, clock=clock)
    client = TestClient(app)
    raw_body = _sample_payload()

    missing_sig = client.post(
        "/webhooks/orders",
        content=raw_body,
        headers={"X-Order-Timestamp": str(int(clock()))},
    )
    assert missing_sig.status_code == 401

    bad_sig_headers = _signed_headers("wrong-secret", int(clock()), raw_body)
    bad_sig = client.post("/webhooks/orders", content=raw_body, headers=bad_sig_headers)
    assert bad_sig.status_code == 401

    stale_ts = int(clock()) - settings.max_timestamp_skew_seconds - 1
    stale_headers = _signed_headers(settings.webhook_secret, stale_ts, raw_body)
    stale = client.post("/webhooks/orders", content=raw_body, headers=stale_headers)
    assert stale.status_code == 401


def test_webhook_rejects_oversized_content_length_and_streamed_body(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    app = create_app(settings=settings, store=store, clock=clock)
    client = TestClient(app)

    oversized = b"x" * (settings.max_body_bytes + 1)
    headers = _signed_headers(settings.webhook_secret, int(clock()), oversized)
    by_length = client.post("/webhooks/orders", content=oversized, headers=headers)
    assert by_length.status_code == 413

    def chunk_stream() -> Iterator[bytes]:
        chunk = b"a" * 300
        for _ in range(5):
            yield chunk

    stream_headers = {
        "Content-Type": "application/json",
        "X-Order-Timestamp": str(int(clock())),
        "X-Order-Signature": "sha256=dummy",
    }
    by_stream = client.post("/webhooks/orders", content=chunk_stream(), headers=stream_headers)
    assert by_stream.status_code == 413


def test_webhook_rejects_invalid_json_and_schema(
    settings: Settings,
    store: EventStore,
    clock: FakeClock,
) -> None:
    app = create_app(settings=settings, store=store, clock=clock)
    client = TestClient(app)

    bad_json = b"{not-json"
    bad_json_headers = _signed_headers(settings.webhook_secret, int(clock()), bad_json)
    bad_json_res = client.post("/webhooks/orders", content=bad_json, headers=bad_json_headers)
    assert bad_json_res.status_code == 400

    bad_schema = json.dumps({"event_id": "evt-x"}).encode("utf-8")
    bad_schema_headers = _signed_headers(settings.webhook_secret, int(clock()), bad_schema)
    bad_schema_res = client.post("/webhooks/orders", content=bad_schema, headers=bad_schema_headers)
    assert bad_schema_res.status_code == 422
