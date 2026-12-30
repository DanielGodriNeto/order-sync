"""FastAPI application factory for order-sync webhook ingestion."""

import json
import logging
import threading
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from order_sync.config import Settings
from order_sync.invoice_client import InvoiceClient
from order_sync.models import (
    EventListResponse,
    EventStatus,
    HealthResponse,
    OrderWebhookPayload,
    RetryResponse,
    WebhookAcceptedResponse,
)
from order_sync.security import (
    WebhookVerificationError,
    verify_admin_token,
    verify_webhook_signature,
)
from order_sync.storage import EventStore
from order_sync.worker import OrderWorker

logger = logging.getLogger(__name__)


async def _read_bounded_body(request: Request, max_body_bytes: int) -> bytes:
    """Read request body via streaming while enforcing max_body_bytes."""
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            declared_size = int(content_length)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Invalid Content-Length header",
            ) from exc
        if declared_size > max_body_bytes:
            raise HTTPException(
                status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                detail="Webhook body exceeds size limit",
            )

    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > max_body_bytes:
            raise HTTPException(
                status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                detail="Webhook body exceeds size limit",
            )
        chunks.append(chunk)
    return b"".join(chunks)


def create_app(
    settings: Settings,
    store: EventStore | None = None,
    client: InvoiceClient | None = None,
    start_worker: bool = True,
    clock: Callable[[], float] = time.time,
) -> FastAPI:
    """Build and configure the FastAPI application."""
    event_store = store if store is not None else EventStore(settings.db_path, clock=clock)
    event_store.init_schema()

    owns_client = client is None
    invoice_client = (
        client
        if client is not None
        else InvoiceClient(
            base_url=settings.invoice_api_url,
            api_key=settings.invoice_api_key,
            timeout_seconds=settings.request_timeout_seconds,
            clock=clock,
        )
    )

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        stop_event = threading.Event()
        worker_thread: threading.Thread | None = None
        if start_worker:
            worker = OrderWorker(
                store=event_store,
                client=invoice_client,
                settings=settings,
                clock=clock,
            )
            worker_thread = threading.Thread(
                target=worker.run_forever,
                args=(stop_event,),
                name="order-sync-worker",
                daemon=True,
            )
            worker_thread.start()
        try:
            yield
        finally:
            stop_event.set()
            if worker_thread is not None:
                worker_thread.join(timeout=5.0)
            if owns_client:
                invoice_client.close()

    app = FastAPI(title="order-sync", version="0.1.0", lifespan=lifespan)
    app.state.settings = settings
    app.state.store = event_store
    app.state.invoice_client = invoice_client

    @app.get("/health", response_model=HealthResponse)
    async def health() -> HealthResponse:
        return HealthResponse()

    @app.post(
        "/webhooks/orders",
        response_model=WebhookAcceptedResponse,
        status_code=status.HTTP_202_ACCEPTED,
    )
    async def ingest_order_webhook(request: Request) -> JSONResponse:
        raw_body = await _read_bounded_body(request, settings.max_body_bytes)

        try:
            verify_webhook_signature(
                secret=settings.webhook_secret,
                timestamp_header=request.headers.get("x-order-timestamp"),
                signature_header=request.headers.get("x-order-signature"),
                raw_body=raw_body,
                now=clock(),
                max_skew_seconds=settings.max_timestamp_skew_seconds,
            )
        except WebhookVerificationError as exc:
            logger.warning("Rejected webhook signature verification: %s", exc)
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail=str(exc),
            ) from exc

        try:
            parsed = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Request body must be valid UTF-8 JSON",
            ) from exc

        try:
            payload = OrderWebhookPayload.model_validate(parsed)
        except ValidationError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=exc.errors(include_context=False),
            ) from exc

        idempotency_key = f"inv-{payload.order_id}"
        record, created = event_store.insert_event(
            event_id=payload.event_id,
            order_id=payload.order_id,
            payload_json=payload.model_dump_json(),
            idempotency_key=idempotency_key,
        )

        logger.info(
            "Accepted order webhook event_id=%s order_id=%s duplicate=%s",
            record.event_id,
            record.order_id,
            not created,
        )
        response_body = WebhookAcceptedResponse(
            event_id=record.event_id,
            order_id=record.order_id,
            status=record.status,
            duplicate=not created,
        )
        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content=response_body.model_dump(),
        )

    def _require_admin(request: Request) -> None:
        if not verify_admin_token(settings.admin_token, request.headers.get("authorization")):
            logger.warning("Rejected unauthorized admin request path=%s", request.url.path)
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing admin token",
            )

    @app.get("/events", response_model=EventListResponse)
    async def list_events(
        request: Request,
        event_status: Annotated[EventStatus | None, Query(alias="status")] = None,
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> EventListResponse:
        _require_admin(request)
        events = event_store.list_events(status=event_status, limit=limit, offset=offset)
        return EventListResponse(events=events, count=len(events))

    @app.post("/events/{event_id}/retry", response_model=RetryResponse)
    async def retry_event(event_id: str, request: Request) -> RetryResponse:
        _require_admin(request)
        existing = event_store.get_event(event_id)
        if existing is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Event not found",
            )
        if existing.status != "failed":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=f"Only failed events can be retried (current status: {existing.status})",
            )
        updated = event_store.reset_event_for_retry(event_id)
        if updated is None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Event status changed before retry could be applied",
            )
        logger.info("Re-queued failed event_id=%s for retry", updated.event_id)
        return RetryResponse(event_id=updated.event_id, status=updated.status)

    return app
