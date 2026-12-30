"""Tests for the httpx-based InvoiceClient using MockTransport (zero network)."""

from datetime import UTC, datetime
from email.utils import format_datetime

import httpx
import pytest

from order_sync.invoice_client import (
    InvoiceClient,
    PermanentInvoiceError,
    TemporaryInvoiceError,
    parse_retry_after,
)
from order_sync.models import InvoiceRequest, OrderLineItem
from tests.conftest import FakeClock


def _sample_request() -> InvoiceRequest:
    return InvoiceRequest(
        order_id="ORD-1001",
        customer_email="customer@example.test",
        currency="USD",
        items=[
            OrderLineItem(
                sku="SKU-001",
                description="Fictional widget",
                quantity=2,
                unit_price_cents=1250,
            )
        ],
        total_cents=2500,
    )


def test_create_invoice_success_sends_headers_and_closes(clock: FakeClock) -> None:
    captured: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["path"] = request.url.path
        captured["idempotency_key"] = request.headers["idempotency-key"]
        captured["authorization"] = request.headers["authorization"]
        return httpx.Response(
            201,
            json={
                "invoice_id": "INV-1",
                "order_id": "ORD-1001",
                "total_cents": 2500,
                "status": "created",
            },
        )

    client = InvoiceClient(
        base_url="http://127.0.0.1:9999",
        api_key="test-key",
        timeout_seconds=5.0,
        transport=httpx.MockTransport(handler),
        clock=clock,
    )
    response = client.create_invoice(_sample_request(), idempotency_key="inv-evt-1")
    client.close()

    assert response.invoice_id == "INV-1"
    assert response.total_cents == 2500
    assert captured == {
        "method": "POST",
        "path": "/invoices",
        "idempotency_key": "inv-evt-1",
        "authorization": "Bearer test-key",
    }
    assert client._client.is_closed


def test_parse_retry_after_seconds_http_date_and_invalid(clock: FakeClock) -> None:
    now = clock()
    assert parse_retry_after("12", now) == 12.0
    assert parse_retry_after(" 0 ", now) == 0.0

    future = datetime.fromtimestamp(now + 45, tz=UTC)
    assert parse_retry_after(format_datetime(future, usegmt=True), now) == pytest.approx(
        45.0, abs=1.0
    )

    past = datetime.fromtimestamp(now - 10, tz=UTC)
    assert parse_retry_after(format_datetime(past, usegmt=True), now) == 0.0

    assert parse_retry_after(None, now) is None
    assert parse_retry_after("   ", now) is None
    assert parse_retry_after("-5", now) is None
    assert parse_retry_after("not-a-date", now) is None
    assert parse_retry_after("\u00b2", now) is None
    assert parse_retry_after("9" * 400, now) is None
    assert parse_retry_after("9" * 5000, now) is None


@pytest.mark.parametrize("status_code", [429, 500, 503])
def test_create_invoice_raises_temporary_error_on_retryable_status(
    status_code: int,
    clock: FakeClock,
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code, headers={"Retry-After": "7"}, text="busy")

    client = InvoiceClient(
        base_url="http://127.0.0.1:9999",
        api_key="test-key",
        timeout_seconds=5.0,
        transport=httpx.MockTransport(handler),
        clock=clock,
    )
    with pytest.raises(TemporaryInvoiceError) as exc_info:
        client.create_invoice(_sample_request(), idempotency_key="inv-evt-1")
    client.close()

    assert str(status_code) in exc_info.value.reason
    assert exc_info.value.retry_after == 7.0


@pytest.mark.parametrize(
    "exc_to_raise",
    [
        httpx.ReadTimeout("timed out"),
        httpx.ConnectError("connection refused"),
    ],
)
def test_create_invoice_raises_temporary_error_on_timeout_and_transport(
    exc_to_raise: Exception,
    clock: FakeClock,
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        raise exc_to_raise

    client = InvoiceClient(
        base_url="http://127.0.0.1:9999",
        api_key="test-key",
        timeout_seconds=5.0,
        transport=httpx.MockTransport(handler),
        clock=clock,
    )
    with pytest.raises(TemporaryInvoiceError):
        client.create_invoice(_sample_request(), idempotency_key="inv-evt-1")
    client.close()


@pytest.mark.parametrize("status_code", [400, 404, 422])
def test_create_invoice_raises_permanent_error_on_client_status(
    status_code: int,
    clock: FakeClock,
) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code, text="rejected customer@example.test")

    client = InvoiceClient(
        base_url="http://127.0.0.1:9999",
        api_key="test-key",
        timeout_seconds=5.0,
        transport=httpx.MockTransport(handler),
        clock=clock,
    )
    with pytest.raises(PermanentInvoiceError) as exc_info:
        client.create_invoice(_sample_request(), idempotency_key="inv-evt-1")
    client.close()

    assert exc_info.value.reason == f"HTTP {status_code}: client error"
    assert "customer@example.test" not in exc_info.value.reason
    assert "rejected" not in exc_info.value.reason


def test_create_invoice_raises_permanent_error_on_invalid_response(clock: FakeClock) -> None:
    def bad_json(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(201, content=b"{invalid")

    def bad_schema(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(201, json={"unexpected": True})

    client_json = InvoiceClient(
        base_url="http://127.0.0.1:9999",
        api_key="test-key",
        timeout_seconds=5.0,
        transport=httpx.MockTransport(bad_json),
        clock=clock,
    )
    with pytest.raises(PermanentInvoiceError):
        client_json.create_invoice(_sample_request(), idempotency_key="inv-evt-1")
    client_json.close()

    client_schema = InvoiceClient(
        base_url="http://127.0.0.1:9999",
        api_key="test-key",
        timeout_seconds=5.0,
        transport=httpx.MockTransport(bad_schema),
        clock=clock,
    )
    with pytest.raises(PermanentInvoiceError):
        client_schema.create_invoice(_sample_request(), idempotency_key="inv-evt-1")
    client_schema.close()
