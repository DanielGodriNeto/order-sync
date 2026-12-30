"""Background worker for processing queued order webhook events."""

import logging
import threading
import time
from collections.abc import Callable

from pydantic import ValidationError

from order_sync.config import Settings
from order_sync.invoice_client import (
    InvoiceClient,
    PermanentInvoiceError,
    TemporaryInvoiceError,
)
from order_sync.models import EventRecord, OrderWebhookPayload, transform_order_to_invoice
from order_sync.storage import EventStore

logger = logging.getLogger(__name__)


def compute_backoff_seconds(
    attempt: int,
    base_seconds: float,
    max_seconds: float,
    retry_after: float | None = None,
    max_retry_after_seconds: float = 3600.0,
) -> float:
    """Compute exponential backoff delay, honoring and capping Retry-After."""
    safe_attempt = max(1, attempt)
    backoff = min(max_seconds, base_seconds * (2 ** (safe_attempt - 1)))
    if retry_after is not None:
        return min(max_retry_after_seconds, max(retry_after, backoff))
    return backoff


class OrderWorker:
    """Claims pending events, creates invoices idempotently, and handles retries."""

    def __init__(
        self,
        store: EventStore,
        client: InvoiceClient,
        settings: Settings,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._store = store
        self._client = client
        self._settings = settings
        self._clock = clock
        self._sleep = sleep

    def recover_stuck(self) -> int:
        """Recover events stuck in processing beyond the configured lease duration."""
        recovered = self._store.recover_stuck_events(
            lease_seconds=self._settings.lease_seconds,
            max_attempts=self._settings.max_attempts,
        )
        if recovered > 0:
            logger.warning("Recovered %d stuck event(s)", recovered)
        return recovered

    def process_one(self) -> bool:
        """Claim and process a single due event. Returns True if an event was claimed."""
        event = self._store.claim_next_event(self._settings.lease_seconds)
        if event is None:
            return False

        try:
            payload = OrderWebhookPayload.model_validate_json(event.payload_json)
        except (ValidationError, ValueError):
            self._mark_failed(event, "invalid stored order payload")
            return True

        invoice_request = transform_order_to_invoice(payload)
        try:
            response = self._client.create_invoice(
                invoice_request,
                idempotency_key=event.idempotency_key,
            )
        except TemporaryInvoiceError as exc:
            self._handle_temporary_error(event, exc)
            return True
        except PermanentInvoiceError as exc:
            self._mark_failed(event, exc.reason)
            return True

        updated = self._store.mark_completed(
            event_id=event.event_id,
            expected_lease_token=event.lease_token,
            invoice_id=response.invoice_id,
        )
        if updated:
            logger.info(
                "Completed event_id=%s order_id=%s invoice_id=%s attempts=%d",
                event.event_id,
                event.order_id,
                response.invoice_id,
                event.attempts,
            )
        else:
            logger.warning(
                "Stale lease prevented completing event_id=%s lease_token=%d",
                event.event_id,
                event.lease_token,
            )
        return True

    def _handle_temporary_error(
        self,
        event: EventRecord,
        exc: TemporaryInvoiceError,
    ) -> None:
        if event.attempts >= self._settings.max_attempts:
            self._mark_failed(event, f"max attempts reached: {exc.reason}")
            return

        delay = compute_backoff_seconds(
            attempt=event.attempts,
            base_seconds=self._settings.base_backoff_seconds,
            max_seconds=self._settings.max_backoff_seconds,
            retry_after=exc.retry_after,
            max_retry_after_seconds=self._settings.max_retry_after_seconds,
        )
        next_attempt_at = self._clock() + delay
        updated = self._store.schedule_retry(
            event_id=event.event_id,
            expected_lease_token=event.lease_token,
            next_attempt_at=next_attempt_at,
            reason=exc.reason,
        )
        if updated:
            logger.info(
                "Scheduled retry event_id=%s order_id=%s attempts=%d delay=%.2fs reason=%s",
                event.event_id,
                event.order_id,
                event.attempts,
                delay,
                exc.reason,
            )
        else:
            logger.warning(
                "Stale lease prevented scheduling retry event_id=%s lease_token=%d",
                event.event_id,
                event.lease_token,
            )

    def _mark_failed(self, event: EventRecord, reason: str) -> None:
        updated = self._store.mark_failed(
            event_id=event.event_id,
            expected_lease_token=event.lease_token,
            reason=reason,
        )
        if updated:
            logger.warning(
                "Marked failed event_id=%s order_id=%s attempts=%d reason=%s",
                event.event_id,
                event.order_id,
                event.attempts,
                reason,
            )
        else:
            logger.warning(
                "Stale lease prevented marking failed event_id=%s lease_token=%d",
                event.event_id,
                event.lease_token,
            )

    def _wait_poll_interval(self, stop_event: threading.Event) -> None:
        if self._sleep is time.sleep:
            stop_event.wait(self._settings.poll_interval_seconds)
        else:
            self._sleep(self._settings.poll_interval_seconds)

    def run_forever(self, stop_event: threading.Event) -> None:
        """Continuously recover stuck events and process due events until stop_event is set."""
        last_recovery = float("-inf")
        try:
            self.recover_stuck()
            last_recovery = self._clock()
        except Exception as exc:
            logger.error("Worker startup recovery failed: %s", type(exc).__name__)
            self._wait_poll_interval(stop_event)

        while not stop_event.is_set():
            try:
                now = self._clock()
                if now - last_recovery >= self._settings.lease_seconds:
                    self.recover_stuck()
                    last_recovery = now

                if self.process_one():
                    continue
            except Exception as exc:
                logger.error("Worker loop iteration failed: %s", type(exc).__name__)

            self._wait_poll_interval(stop_event)
