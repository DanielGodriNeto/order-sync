"""Environment-only configuration loading and validation."""

import math
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    """Runtime settings for the order-sync service."""

    webhook_secret: str
    admin_token: str
    invoice_api_url: str
    invoice_api_key: str
    db_path: Path = Path("order_sync.db")
    max_body_bytes: int = 65536
    max_timestamp_skew_seconds: int = 300
    max_attempts: int = 5
    base_backoff_seconds: float = 1.0
    max_backoff_seconds: float = 60.0
    max_retry_after_seconds: float = 3600.0
    lease_seconds: float = 30.0
    poll_interval_seconds: float = 0.5
    request_timeout_seconds: float = 5.0


def _require_str(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def _optional_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be an integer") from exc
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"Environment variable {name} must be a finite positive number")
    return value


def _optional_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be a number") from exc
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"Environment variable {name} must be a finite positive number")
    return value


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Load and validate service settings from environment variables.

    Raises ValueError if any required secret or URL is missing or blank.
    """
    source = os.environ if env is None else env
    db_raw = source.get("ORDER_SYNC_DB_PATH", "").strip()
    return Settings(
        webhook_secret=_require_str(source, "ORDER_SYNC_WEBHOOK_SECRET"),
        admin_token=_require_str(source, "ORDER_SYNC_ADMIN_TOKEN"),
        invoice_api_url=_require_str(source, "ORDER_SYNC_INVOICE_API_URL"),
        invoice_api_key=_require_str(source, "ORDER_SYNC_INVOICE_API_KEY"),
        db_path=Path(db_raw) if db_raw else Path("order_sync.db"),
        max_body_bytes=_optional_int(source, "ORDER_SYNC_MAX_BODY_BYTES", 65536),
        max_timestamp_skew_seconds=_optional_int(
            source, "ORDER_SYNC_MAX_TIMESTAMP_SKEW_SECONDS", 300
        ),
        max_attempts=_optional_int(source, "ORDER_SYNC_MAX_ATTEMPTS", 5),
        base_backoff_seconds=_optional_float(source, "ORDER_SYNC_BASE_BACKOFF_SECONDS", 1.0),
        max_backoff_seconds=_optional_float(source, "ORDER_SYNC_MAX_BACKOFF_SECONDS", 60.0),
        max_retry_after_seconds=_optional_float(
            source, "ORDER_SYNC_MAX_RETRY_AFTER_SECONDS", 3600.0
        ),
        lease_seconds=_optional_float(source, "ORDER_SYNC_LEASE_SECONDS", 30.0),
        poll_interval_seconds=_optional_float(source, "ORDER_SYNC_POLL_INTERVAL_SECONDS", 0.5),
        request_timeout_seconds=_optional_float(source, "ORDER_SYNC_REQUEST_TIMEOUT_SECONDS", 5.0),
    )
