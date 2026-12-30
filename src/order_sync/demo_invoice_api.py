"""Local fake invoicing API for demos and offline end-to-end testing."""

import json
import threading
from dataclasses import dataclass, field

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from order_sync.models import InvoiceRequest, InvoiceResponse


@dataclass
class _DemoInvoiceState:
    fail_remaining: int
    lock: threading.Lock = field(default_factory=threading.Lock)
    invoices_by_key: dict[str, InvoiceResponse] = field(default_factory=dict)
    transient_failures_returned: int = 0
    duplicate_hits: int = 0
    permanent_failures: int = 0


def create_demo_invoice_app(fail_first_n: int = 2) -> FastAPI:
    """Create a local fake invoicing API with transient failures and idempotency."""
    state = _DemoInvoiceState(fail_remaining=max(0, fail_first_n))
    app = FastAPI(title="demo-invoice-api", version="0.1.0")
    app.state.demo_state = state

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/stats")
    async def stats() -> dict[str, int]:
        with state.lock:
            return {
                "unique_invoices": len(state.invoices_by_key),
                "transient_failures_returned": state.transient_failures_returned,
                "duplicate_hits": state.duplicate_hits,
                "permanent_failures": state.permanent_failures,
            }

    @app.post("/invoices")
    async def create_invoice(request: Request) -> JSONResponse:
        idempotency_key = request.headers.get("idempotency-key", "").strip()
        if not idempotency_key:
            with state.lock:
                state.permanent_failures += 1
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={"detail": "Missing Idempotency-Key header"},
            )

        raw_body = await request.body()
        try:
            parsed = json.loads(raw_body.decode("utf-8"))
            invoice_req = InvoiceRequest.model_validate(parsed)
        except (UnicodeDecodeError, json.JSONDecodeError, ValidationError):
            with state.lock:
                state.permanent_failures += 1
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={"detail": "Invalid invoice request payload"},
            )

        if invoice_req.order_id.startswith("BAD-"):
            with state.lock:
                state.permanent_failures += 1
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={"detail": f"Order {invoice_req.order_id} rejected as invalid"},
            )

        with state.lock:
            existing = state.invoices_by_key.get(idempotency_key)
            if existing is not None:
                state.duplicate_hits += 1
                return JSONResponse(
                    status_code=status.HTTP_200_OK,
                    content=existing.model_dump(),
                )

            if state.fail_remaining > 0:
                state.fail_remaining -= 1
                state.transient_failures_returned += 1
                return JSONResponse(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    headers={"Retry-After": "1"},
                    content={"detail": "Temporary upstream outage"},
                )

            invoice_id = f"INV-{len(state.invoices_by_key) + 1:04d}"
            created = InvoiceResponse(
                invoice_id=invoice_id,
                order_id=invoice_req.order_id,
                total_cents=invoice_req.total_cents,
                status="created",
            )
            state.invoices_by_key[idempotency_key] = created
            return JSONResponse(
                status_code=status.HTTP_201_CREATED,
                content=created.model_dump(),
            )

    return app
