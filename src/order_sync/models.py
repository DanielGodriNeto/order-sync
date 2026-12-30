"""Pydantic v2 data models and pure order-to-invoice transformation."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

EventStatus = Literal["pending", "processing", "completed", "failed"]


class OrderLineItem(BaseModel):
    """Single item in an incoming order webhook payload."""

    model_config = ConfigDict(extra="forbid")

    sku: str = Field(min_length=1, max_length=64)
    description: str = Field(min_length=1, max_length=256)
    quantity: int = Field(gt=0)
    unit_price_cents: int = Field(ge=0)


class OrderWebhookPayload(BaseModel):
    """Validated payload sent by the storefront webhook."""

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1, max_length=128)
    order_id: str = Field(min_length=1, max_length=128)
    customer_email: str = Field(min_length=3, max_length=254)
    currency: str = Field(min_length=3, max_length=3)
    items: list[OrderLineItem] = Field(min_length=1)
    created_at: str | None = None

    @field_validator("currency")
    @classmethod
    def _uppercase_currency(cls, value: str) -> str:
        return value.upper()


class InvoiceRequest(BaseModel):
    """Request body sent to the downstream invoicing API."""

    order_id: str
    customer_email: str
    currency: str
    items: list[OrderLineItem]
    total_cents: int = Field(ge=0)


class InvoiceResponse(BaseModel):
    """Response returned by the downstream invoicing API."""

    invoice_id: str
    order_id: str
    total_cents: int
    status: str


class EventRecord(BaseModel):
    """Persistent representation of a webhook event stored in SQLite."""

    event_id: str
    order_id: str
    idempotency_key: str
    payload_json: str
    status: EventStatus
    attempts: int
    lease_token: int
    next_attempt_at: float
    locked_at: float | None
    invoice_id: str | None
    last_error: str | None
    created_at: float
    updated_at: float
    completed_at: float | None


class WebhookAcceptedResponse(BaseModel):
    """Response returned with HTTP 202 when a webhook is accepted."""

    event_id: str
    order_id: str
    status: EventStatus
    duplicate: bool = False


class EventListResponse(BaseModel):
    """Paginated list of stored events for admin inspection."""

    events: list[EventRecord]
    count: int


class RetryResponse(BaseModel):
    """Response returned when a failed event is re-queued for retry."""

    event_id: str
    status: EventStatus


class HealthResponse(BaseModel):
    """Health check response."""

    status: Literal["ok"] = "ok"


def transform_order_to_invoice(payload: OrderWebhookPayload) -> InvoiceRequest:
    """Convert a validated order webhook payload into an invoice request."""
    total_cents = sum(item.quantity * item.unit_price_cents for item in payload.items)
    return InvoiceRequest(
        order_id=payload.order_id,
        customer_email=payload.customer_email,
        currency=payload.currency,
        items=payload.items,
        total_cents=total_cents,
    )
