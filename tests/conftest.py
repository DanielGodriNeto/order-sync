"""Shared pytest fixtures for order-sync tests."""

from pathlib import Path

import pytest

from order_sync.config import Settings
from order_sync.storage import EventStore


class FakeClock:
    """Deterministic injectable clock for unit tests."""

    def __init__(self, initial: float = 1_700_000_000.0) -> None:
        self._now = initial

    def __call__(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(
        webhook_secret="test-webhook-secret",
        admin_token="test-admin-token",
        invoice_api_url="http://127.0.0.1:9999",
        invoice_api_key="test-invoice-api-key",
        db_path=tmp_path / "events.db",
        max_body_bytes=1024,
        max_timestamp_skew_seconds=300,
        max_attempts=3,
        lease_seconds=30.0,
    )


@pytest.fixture
def store(settings: Settings, clock: FakeClock) -> EventStore:
    event_store = EventStore(settings.db_path, clock=clock)
    event_store.init_schema()
    return event_store
