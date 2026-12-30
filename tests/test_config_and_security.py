"""Tests for environment configuration loading, webhook signing, and bearer auth."""

import pytest

from order_sync.config import load_settings
from order_sync.models import OrderLineItem, OrderWebhookPayload, transform_order_to_invoice
from order_sync.security import (
    WebhookVerificationError,
    compute_signature,
    verify_admin_token,
    verify_webhook_signature,
)


def _valid_env() -> dict[str, str]:
    return {
        "ORDER_SYNC_WEBHOOK_SECRET": "sec-123",
        "ORDER_SYNC_ADMIN_TOKEN": "adm-456",
        "ORDER_SYNC_INVOICE_API_URL": "http://127.0.0.1:8080",
        "ORDER_SYNC_INVOICE_API_KEY": "key-789",
    }


def test_load_settings_valid_env() -> None:
    cfg = load_settings(_valid_env())
    assert cfg.webhook_secret == "sec-123"
    assert cfg.admin_token == "adm-456"
    assert cfg.invoice_api_url == "http://127.0.0.1:8080"
    assert cfg.invoice_api_key == "key-789"
    assert cfg.max_body_bytes == 65536
    assert cfg.max_timestamp_skew_seconds == 300
    assert cfg.max_retry_after_seconds == 3600.0


@pytest.mark.parametrize(
    "missing_key",
    [
        "ORDER_SYNC_WEBHOOK_SECRET",
        "ORDER_SYNC_ADMIN_TOKEN",
        "ORDER_SYNC_INVOICE_API_URL",
        "ORDER_SYNC_INVOICE_API_KEY",
    ],
)
def test_load_settings_missing_or_blank_required_raises(missing_key: str) -> None:
    env = _valid_env()
    del env[missing_key]
    with pytest.raises(ValueError, match=missing_key):
        load_settings(env)

    env[missing_key] = "   "
    with pytest.raises(ValueError, match=missing_key):
        load_settings(env)


def test_load_settings_rejects_invalid_numeric_env() -> None:
    env = _valid_env()
    env["ORDER_SYNC_MAX_BODY_BYTES"] = "0"
    with pytest.raises(ValueError, match="ORDER_SYNC_MAX_BODY_BYTES"):
        load_settings(env)

    env["ORDER_SYNC_MAX_BODY_BYTES"] = "abc"
    with pytest.raises(ValueError, match="ORDER_SYNC_MAX_BODY_BYTES"):
        load_settings(env)


@pytest.mark.parametrize(
    ("key", "bad_value"),
    [
        ("ORDER_SYNC_LEASE_SECONDS", "nan"),
        ("ORDER_SYNC_LEASE_SECONDS", "inf"),
        ("ORDER_SYNC_LEASE_SECONDS", "-inf"),
        ("ORDER_SYNC_MAX_BACKOFF_SECONDS", "inf"),
    ],
)
def test_load_settings_rejects_non_finite_float_env(key: str, bad_value: str) -> None:
    env = _valid_env()
    env[key] = bad_value
    with pytest.raises(ValueError, match=key):
        load_settings(env)


def test_verify_webhook_signature_happy_and_exact_boundary() -> None:
    secret = "webhook-secret"
    body = b'{"event_id":"evt-1"}'
    now = 1_700_000_300.0

    for ts in (1_700_000_000, 1_700_000_300, 1_700_000_600):
        sig = compute_signature(secret, ts, body)
        verify_webhook_signature(
            secret=secret,
            timestamp_header=str(ts),
            signature_header=sig,
            raw_body=body,
            now=now,
            max_skew_seconds=300,
        )


def test_verify_webhook_signature_rejects_tampered_body_and_wrong_secret() -> None:
    ts = 1_700_000_000
    body = b'{"event_id":"evt-1"}'
    sig = compute_signature("right-secret", ts, body)

    with pytest.raises(WebhookVerificationError, match="Invalid webhook signature"):
        verify_webhook_signature("right-secret", str(ts), sig, b'{"event_id":"evt-2"}', ts, 300)

    with pytest.raises(WebhookVerificationError, match="Invalid webhook signature"):
        verify_webhook_signature("wrong-secret", str(ts), sig, body, ts, 300)


def test_verify_webhook_signature_requires_sha256_prefix() -> None:
    ts = 1_700_000_000
    body = b"{}"
    raw_hex = compute_signature("s", ts, body).removeprefix("sha256=")

    with pytest.raises(WebhookVerificationError, match="Missing or malformed"):
        verify_webhook_signature("s", str(ts), raw_hex, body, ts, 300)


def test_verify_webhook_signature_rejects_non_ascii_header() -> None:
    ts = 1_700_000_000
    with pytest.raises(WebhookVerificationError, match="Invalid webhook signature"):
        verify_webhook_signature("s", str(ts), "sha256=\u00e9", b"{}", ts, 300)


@pytest.mark.parametrize("ts_header", [None, "", "   ", "not-a-number", "-10", "\u00b2"])
def test_verify_webhook_signature_rejects_missing_or_malformed_timestamp(
    ts_header: str | None,
) -> None:
    with pytest.raises(WebhookVerificationError):
        verify_webhook_signature("s", ts_header, "sha256=abc", b"{}", 1_700_000_000.0, 300)


@pytest.mark.parametrize("ts", [1_699_999_699, 1_700_000_301])
def test_verify_webhook_signature_rejects_expired_or_future_timestamp(ts: int) -> None:
    body = b"{}"
    sig = compute_signature("s", ts, body)
    with pytest.raises(WebhookVerificationError, match="skew"):
        verify_webhook_signature("s", str(ts), sig, body, 1_700_000_000.0, 300)


def test_verify_admin_token() -> None:
    assert verify_admin_token("secret-token", "Bearer secret-token") is True
    assert verify_admin_token("secret-token", "bearer secret-token") is True
    assert verify_admin_token("secret-token", "Bearer wrong") is False
    assert verify_admin_token("secret-token", "Bearer \u00e9") is False
    assert verify_admin_token("\u00e9-secret", "Bearer \u00e9-secret") is True
    assert verify_admin_token("\u00e9-secret", "Bearer wrong") is False
    assert verify_admin_token("secret-token", "Basic secret-token") is False
    assert verify_admin_token("secret-token", "Bearer ") is False
    assert verify_admin_token("secret-token", None) is False
    assert verify_admin_token("", "Bearer ") is False


def test_transform_order_to_invoice_computes_total_and_normalizes_currency() -> None:
    payload = OrderWebhookPayload(
        event_id="evt-100",
        order_id="ORD-100",
        customer_email="buyer@example.test",
        currency="usd",
        items=[
            OrderLineItem(sku="A-1", description="Widget", quantity=2, unit_price_cents=500),
            OrderLineItem(sku="B-2", description="Cable", quantity=3, unit_price_cents=150),
        ],
    )
    invoice = transform_order_to_invoice(payload)
    assert invoice.currency == "USD"
    assert invoice.total_cents == 1450
    assert invoice.order_id == "ORD-100"
