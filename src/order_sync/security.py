"""HMAC-SHA256 webhook verification, replay protection, and bearer token checks."""

import hashlib
import hmac

SIGNATURE_PREFIX = "sha256="


class WebhookVerificationError(ValueError):
    """Raised when webhook timestamp or HMAC signature verification fails."""


def compute_signature(secret: str, timestamp: int, raw_body: bytes) -> str:
    """Compute the canonical sha256=<hex> HMAC signature for a webhook payload."""
    signing_input = f"{timestamp}.".encode() + raw_body
    digest = hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).hexdigest()
    return f"{SIGNATURE_PREFIX}{digest}"


def verify_webhook_signature(
    secret: str,
    timestamp_header: str | None,
    signature_header: str | None,
    raw_body: bytes,
    now: float,
    max_skew_seconds: int,
) -> None:
    """Verify webhook timestamp skew and HMAC-SHA256 signature over raw bytes.

    Raises WebhookVerificationError on missing, malformed, expired, or invalid values.
    """
    if not timestamp_header or not timestamp_header.strip():
        raise WebhookVerificationError("Missing webhook timestamp header")

    raw_ts = timestamp_header.strip()
    if not (raw_ts.isascii() and raw_ts.isdigit()):
        raise WebhookVerificationError("Malformed webhook timestamp header")

    timestamp = int(raw_ts)
    if abs(now - timestamp) > max_skew_seconds:
        raise WebhookVerificationError("Webhook timestamp outside allowed skew window")

    if not signature_header or not signature_header.startswith(SIGNATURE_PREFIX):
        raise WebhookVerificationError("Missing or malformed webhook signature header")

    expected = compute_signature(secret, timestamp, raw_body)
    if not hmac.compare_digest(expected.encode("utf-8"), signature_header.encode("utf-8")):
        raise WebhookVerificationError("Invalid webhook signature")


def verify_admin_token(expected_token: str, authorization_header: str | None) -> bool:
    """Check an Authorization Bearer header in constant time."""
    if not expected_token or not authorization_header:
        return False
    parts = authorization_header.split(" ", maxsplit=1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return False
    provided_token = parts[1].strip()
    if not provided_token:
        return False
    return hmac.compare_digest(expected_token.encode("utf-8"), provided_token.encode("utf-8"))
