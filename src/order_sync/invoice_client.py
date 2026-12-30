"""HTTP client for the downstream invoicing API."""

import time
from collections.abc import Callable
from datetime import UTC
from email.utils import parsedate_to_datetime

import httpx
from pydantic import ValidationError

from order_sync.models import InvoiceRequest, InvoiceResponse


class TemporaryInvoiceError(Exception):
    """Raised on retryable invoice API failures (timeout, transport, 429, 5xx)."""

    def __init__(self, reason: str, retry_after: float | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.retry_after = retry_after


class PermanentInvoiceError(Exception):
    """Raised on non-retryable invoice API failures (4xx except 429, bad response)."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def parse_retry_after(value: str | None, now: float) -> float | None:
    """Parse a Retry-After header (delta-seconds or HTTP-date) into delay seconds."""
    if value is None:
        return None
    raw = value.strip()
    if not raw:
        return None
    if raw.isascii() and raw.isdigit():
        try:
            return float(int(raw))
        except (ValueError, OverflowError):
            return None
    try:
        dt = parsedate_to_datetime(raw)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return max(0.0, dt.timestamp() - now)


def _format_http_error(status_code: int) -> str:
    """Build a short status-only error reason without copying response bodies."""
    return f"HTTP {status_code}: client error"


class InvoiceClient:
    """Synchronous httpx client that sends idempotent invoice creation requests."""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        timeout_seconds: float,
        transport: httpx.BaseTransport | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._api_key = api_key
        self._clock = clock
        self._client = httpx.Client(
            base_url=base_url.rstrip("/"),
            timeout=timeout_seconds,
            transport=transport,
        )

    def create_invoice(
        self,
        request: InvoiceRequest,
        idempotency_key: str,
    ) -> InvoiceResponse:
        """Create an invoice idempotently via POST /invoices."""
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Idempotency-Key": idempotency_key,
        }
        try:
            response = self._client.post(
                "/invoices",
                json=request.model_dump(mode="json"),
                headers=headers,
            )
        except httpx.TimeoutException as exc:
            raise TemporaryInvoiceError(f"request timeout: {type(exc).__name__}") from exc
        except httpx.TransportError as exc:
            raise TemporaryInvoiceError(f"transport error: {type(exc).__name__}") from exc

        status_code = response.status_code
        if status_code == 429:
            retry_after = parse_retry_after(response.headers.get("retry-after"), self._clock())
            raise TemporaryInvoiceError("HTTP 429: rate limited", retry_after=retry_after)
        if 500 <= status_code < 600:
            retry_after = parse_retry_after(response.headers.get("retry-after"), self._clock())
            raise TemporaryInvoiceError(
                f"HTTP {status_code}: upstream error",
                retry_after=retry_after,
            )
        if 400 <= status_code < 500:
            raise PermanentInvoiceError(_format_http_error(status_code))
        if not (200 <= status_code < 300):
            raise PermanentInvoiceError(f"HTTP {status_code}: unexpected status")

        try:
            data = response.json()
        except ValueError as exc:
            raise PermanentInvoiceError("Invalid JSON in invoice API response") from exc

        try:
            return InvoiceResponse.model_validate(data)
        except ValidationError as exc:
            raise PermanentInvoiceError("Invalid invoice API response schema") from exc

    def close(self) -> None:
        """Close the underlying HTTP client."""
        self._client.close()
