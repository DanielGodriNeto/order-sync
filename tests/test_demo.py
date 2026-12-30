"""Tests for the fake invoice API and end-to-end local demo runner."""

import json
import time
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from order_sync.app import create_app
from order_sync.config import Settings
from order_sync.demo import _ThreadedServer, _wait_for_terminal_events, run_demo
from order_sync.demo_invoice_api import create_demo_invoice_app
from order_sync.security import compute_signature


def _sample_invoice_payload(order_id: str = "ORD-1001") -> dict[str, object]:
    return {
        "order_id": order_id,
        "customer_email": "alice@example.test",
        "currency": "USD",
        "items": [
            {
                "sku": "SKU-001",
                "description": "Fictional Widget",
                "quantity": 1,
                "unit_price_cents": 1500,
            }
        ],
        "total_cents": 1500,
    }


def test_demo_invoice_api_fails_first_n_then_deduplicates() -> None:
    app = create_demo_invoice_app(fail_first_n=2)
    headers = {"Idempotency-Key": "inv-evt-1"}

    with TestClient(app) as client:
        r1 = client.post("/invoices", json=_sample_invoice_payload(), headers=headers)
        r2 = client.post("/invoices", json=_sample_invoice_payload(), headers=headers)
        assert r1.status_code == 503
        assert r2.status_code == 503
        assert r1.headers.get("retry-after") == "1"

        created = client.post("/invoices", json=_sample_invoice_payload(), headers=headers)
        assert created.status_code == 201
        created_body = created.json()

        duplicate = client.post("/invoices", json=_sample_invoice_payload(), headers=headers)
        assert duplicate.status_code == 200
        assert duplicate.json()["invoice_id"] == created_body["invoice_id"]

        stats = client.get("/stats").json()
        assert stats == {
            "unique_invoices": 1,
            "transient_failures_returned": 2,
            "duplicate_hits": 1,
            "permanent_failures": 0,
        }


def test_demo_invoice_api_rejects_bad_orders_and_invalid_requests() -> None:
    app = create_demo_invoice_app(fail_first_n=0)

    with TestClient(app) as client:
        missing_key = client.post("/invoices", json=_sample_invoice_payload())
        assert missing_key.status_code == 400

        bad_json = client.post(
            "/invoices",
            content=b"{not-json",
            headers={"Idempotency-Key": "inv-bad-json", "Content-Type": "application/json"},
        )
        assert bad_json.status_code == 400

        bad_order = client.post(
            "/invoices",
            json=_sample_invoice_payload(order_id="BAD-9001"),
            headers={"Idempotency-Key": "inv-bad-order"},
        )
        assert bad_order.status_code == 400

        stats = client.get("/stats").json()
        assert stats["permanent_failures"] == 3
        assert stats["unique_invoices"] == 0


def test_same_order_different_event_ids_creates_single_invoice(tmp_path: Path) -> None:
    webhook_secret = "test-webhook-secret"
    admin_token = "test-admin-token"
    invoice_server = _ThreadedServer(create_demo_invoice_app(fail_first_n=0))
    invoice_server.start()
    app_server: _ThreadedServer | None = None
    try:
        settings = Settings(
            webhook_secret=webhook_secret,
            admin_token=admin_token,
            invoice_api_url=invoice_server.base_url,
            invoice_api_key="test-invoice-key",
            db_path=tmp_path / "same_order.db",
            poll_interval_seconds=0.05,
            request_timeout_seconds=3.0,
        )
        app_server = _ThreadedServer(create_app(settings=settings, start_worker=True))
        app_server.start()
        admin_headers = {"Authorization": f"Bearer {admin_token}"}

        with httpx.Client(base_url=app_server.base_url, timeout=5.0) as client:
            for event_id in ("evt-a", "evt-b"):
                payload = {
                    "event_id": event_id,
                    "order_id": "ORD-SHARED-1",
                    "customer_email": "alice@example.test",
                    "currency": "USD",
                    "items": [
                        {
                            "sku": "SKU-001",
                            "description": "Fictional Widget",
                            "quantity": 1,
                            "unit_price_cents": 1500,
                        }
                    ],
                }
                raw_body = json.dumps(payload).encode("utf-8")
                timestamp = int(time.time())
                signature = compute_signature(webhook_secret, timestamp, raw_body)
                resp = client.post(
                    "/webhooks/orders",
                    content=raw_body,
                    headers={
                        "Content-Type": "application/json",
                        "X-Order-Timestamp": str(timestamp),
                        "X-Order-Signature": signature,
                    },
                )
                assert resp.status_code == 202
                assert resp.json()["duplicate"] is False

            events = _wait_for_terminal_events(client, admin_headers, expected_count=2)

        with httpx.Client(base_url=invoice_server.base_url, timeout=5.0) as inv_client:
            stats = inv_client.get("/stats").json()

        assert len(events) == 2
        assert all(e["status"] == "completed" for e in events)
        assert events[0]["invoice_id"] is not None
        assert events[0]["invoice_id"] == events[1]["invoice_id"]
        assert events[0]["idempotency_key"] == "inv-ORD-SHARED-1"
        assert events[1]["idempotency_key"] == "inv-ORD-SHARED-1"
        assert stats["unique_invoices"] == 1
        assert stats["duplicate_hits"] == 1
    finally:
        if app_server is not None:
            app_server.stop()
        invoice_server.stop()


def test_run_demo_end_to_end(capsys: pytest.CaptureFixture[str]) -> None:
    exit_code = run_demo()
    captured = capsys.readouterr()

    assert exit_code == 0
    assert "duplicate webhooks deduplicated: 1" in captured.out
    assert "completed events: 3" in captured.out
    assert "failed events: 1" in captured.out
    assert "unique invoices created: 2" in captured.out
    assert "invoice API duplicate hits: 1" in captured.out
    assert "transient 503s returned: 2" in captured.out
    assert "permanent 400s returned: 1" in captured.out
