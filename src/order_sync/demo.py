"""End-to-end local demo using fictional order data on 127.0.0.1 ephemeral ports."""

import json
import secrets
import socket
import tempfile
import threading
import time
from pathlib import Path

import httpx
import uvicorn
from fastapi import FastAPI

from order_sync.app import create_app
from order_sync.config import Settings
from order_sync.demo_invoice_api import create_demo_invoice_app
from order_sync.security import compute_signature

_FICTIONAL_ORDERS: list[dict[str, object]] = [
    {
        "event_id": "evt-1001",
        "order_id": "ORD-1001",
        "customer_email": "alice@example.test",
        "currency": "USD",
        "items": [
            {
                "sku": "SKU-WIDGET-01",
                "description": "Fictional Widget",
                "quantity": 2,
                "unit_price_cents": 1500,
            }
        ],
    },
    {
        "event_id": "evt-1001",
        "order_id": "ORD-1001",
        "customer_email": "alice@example.test",
        "currency": "USD",
        "items": [
            {
                "sku": "SKU-WIDGET-01",
                "description": "Fictional Widget",
                "quantity": 2,
                "unit_price_cents": 1500,
            }
        ],
    },
    {
        "event_id": "evt-1004",
        "order_id": "ORD-1001",
        "customer_email": "alice@example.test",
        "currency": "USD",
        "items": [
            {
                "sku": "SKU-WIDGET-01",
                "description": "Fictional Widget",
                "quantity": 2,
                "unit_price_cents": 1500,
            }
        ],
    },
    {
        "event_id": "evt-1002",
        "order_id": "ORD-1002",
        "customer_email": "bob@example.test",
        "currency": "EUR",
        "items": [
            {
                "sku": "SKU-GADGET-02",
                "description": "Fictional Gadget",
                "quantity": 1,
                "unit_price_cents": 4200,
            }
        ],
    },
    {
        "event_id": "evt-1003",
        "order_id": "BAD-9001",
        "customer_email": "charlie@example.test",
        "currency": "USD",
        "items": [
            {
                "sku": "SKU-TEST-BAD",
                "description": "Fictional Invalid Order",
                "quantity": 1,
                "unit_price_cents": 500,
            }
        ],
    },
]


class _ThreadedServer:
    def __init__(self, app: FastAPI) -> None:
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.bind(("127.0.0.1", 0))
        self._socket.listen(128)
        self.port = int(self._socket.getsockname()[1])
        self.base_url = f"http://127.0.0.1:{self.port}"
        config = uvicorn.Config(
            app=app,
            host="127.0.0.1",
            port=self.port,
            log_level="warning",
            access_log=False,
        )
        self._server = uvicorn.Server(config=config)
        self._thread = threading.Thread(
            target=self._server.run,
            kwargs={"sockets": [self._socket]},
            daemon=True,
        )

    def start(self) -> None:
        self._thread.start()
        deadline = time.monotonic() + 5.0
        while not self._server.started and time.monotonic() < deadline:
            if not self._thread.is_alive():
                raise RuntimeError(f"Server failed to start on {self.base_url}")
            time.sleep(0.02)
        if not self._server.started:
            raise RuntimeError(f"Timed out waiting for server on {self.base_url}")

    def stop(self) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=5.0)
        self._socket.close()


def _wait_for_terminal_events(
    client: httpx.Client,
    admin_headers: dict[str, str],
    expected_count: int,
    timeout_seconds: float = 15.0,
) -> list[dict[str, object]]:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        response = client.get("/events", headers=admin_headers)
        response.raise_for_status()
        events = list(response.json()["events"])
        if len(events) >= expected_count and all(
            e["status"] in ("completed", "failed") for e in events
        ):
            return events
        time.sleep(0.1)
    response = client.get("/events", headers=admin_headers)
    response.raise_for_status()
    return list(response.json()["events"])


def run_demo() -> int:
    """Run the full local demo and print real observed results."""
    webhook_secret = secrets.token_urlsafe(24)
    admin_token = secrets.token_urlsafe(24)
    invoice_api_key = secrets.token_urlsafe(24)

    with tempfile.TemporaryDirectory(prefix="order-sync-demo-") as tmp_dir:
        invoice_server = _ThreadedServer(create_demo_invoice_app(fail_first_n=2))
        invoice_server.start()
        app_server: _ThreadedServer | None = None
        try:
            settings = Settings(
                webhook_secret=webhook_secret,
                admin_token=admin_token,
                invoice_api_url=invoice_server.base_url,
                invoice_api_key=invoice_api_key,
                db_path=Path(tmp_dir) / "demo_events.db",
                max_attempts=5,
                base_backoff_seconds=0.2,
                max_backoff_seconds=1.0,
                poll_interval_seconds=0.1,
                request_timeout_seconds=3.0,
            )
            app_server = _ThreadedServer(create_app(settings=settings, start_worker=True))
            app_server.start()

            admin_headers = {"Authorization": f"Bearer {admin_token}"}
            duplicates_accepted = 0

            with httpx.Client(base_url=app_server.base_url, timeout=5.0) as client:
                print(
                    f"Sending {len(_FICTIONAL_ORDERS)} fictional order webhooks "
                    "(1 duplicate event_id, 1 repeat order_id)..."
                )
                for order in _FICTIONAL_ORDERS:
                    raw_body = json.dumps(order).encode("utf-8")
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
                    resp.raise_for_status()
                    body = resp.json()
                    if body.get("duplicate"):
                        duplicates_accepted += 1
                    print(
                        f"  POST /webhooks/orders -> {resp.status_code} "
                        f"event_id={body['event_id']} duplicate={body['duplicate']}"
                    )

                events = _wait_for_terminal_events(client, admin_headers, expected_count=4)

            with httpx.Client(base_url=invoice_server.base_url, timeout=5.0) as inv_client:
                stats_resp = inv_client.get("/stats")
                stats_resp.raise_for_status()
                stats = stats_resp.json()

            completed = [e for e in events if e["status"] == "completed"]
            failed = [e for e in events if e["status"] == "failed"]

            print("\nFinal event states:")
            for event in sorted(events, key=lambda item: str(item["event_id"])):
                print(
                    f"  {event['event_id']} ({event['order_id']}): "
                    f"status={event['status']} attempts={event['attempts']} "
                    f"invoice_id={event['invoice_id']} last_error={event['last_error']}"
                )

            print("\nSummary:")
            print(f"  duplicate webhooks deduplicated: {duplicates_accepted}")
            print(f"  completed events: {len(completed)}")
            print(f"  failed events: {len(failed)}")
            print(f"  unique invoices created: {stats['unique_invoices']}")
            print(f"  invoice API duplicate hits: {stats['duplicate_hits']}")
            print(f"  transient 503s returned: {stats['transient_failures_returned']}")
            print(f"  permanent 400s returned: {stats['permanent_failures']}")

            same_order = [e for e in events if e["order_id"] == "ORD-1001"]
            same_invoice = (
                len(same_order) == 2
                and same_order[0]["invoice_id"] is not None
                and same_order[0]["invoice_id"] == same_order[1]["invoice_id"]
            )
            ok = (
                duplicates_accepted == 1
                and len(completed) == 3
                and len(failed) == 1
                and stats["unique_invoices"] == 2
                and stats["duplicate_hits"] == 1
                and stats["transient_failures_returned"] == 2
                and same_invoice
            )
            return 0 if ok else 1
        finally:
            if app_server is not None:
                app_server.stop()
            invoice_server.stop()


if __name__ == "__main__":
    raise SystemExit(run_demo())
