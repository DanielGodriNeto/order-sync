"""SQLite WAL persistence for order webhook events."""

import sqlite3
import time
from collections.abc import Callable
from pathlib import Path

from order_sync.models import EventRecord, EventStatus

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS events (
    event_id        TEXT PRIMARY KEY,
    order_id        TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    payload_json    TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (
        status IN ('pending', 'processing', 'completed', 'failed')
    ),
    attempts        INTEGER NOT NULL DEFAULT 0,
    lease_token     INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL NOT NULL,
    locked_at       REAL,
    invoice_id      TEXT,
    last_error      TEXT,
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL,
    completed_at    REAL
);
CREATE INDEX IF NOT EXISTS idx_events_ready ON events (status, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_events_created ON events (created_at DESC);
"""

_SELECT_COLUMNS = (
    "event_id, order_id, idempotency_key, payload_json, status, attempts, lease_token, "
    "next_attempt_at, locked_at, invoice_id, last_error, created_at, updated_at, completed_at"
)


def _row_to_record(row: sqlite3.Row) -> EventRecord:
    return EventRecord(
        event_id=row["event_id"],
        order_id=row["order_id"],
        idempotency_key=row["idempotency_key"],
        payload_json=row["payload_json"],
        status=row["status"],
        attempts=row["attempts"],
        lease_token=row["lease_token"],
        next_attempt_at=row["next_attempt_at"],
        locked_at=row["locked_at"],
        invoice_id=row["invoice_id"],
        last_error=row["last_error"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        completed_at=row["completed_at"],
    )


class EventStore:
    """Thread-safe SQLite event store opening a short-lived connection per operation."""

    def __init__(self, db_path: str | Path, clock: Callable[[], float] = time.time) -> None:
        self._db_path = Path(db_path)
        self._clock = clock

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._db_path, timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 5000")
        return conn

    def init_schema(self) -> None:
        """Create the events table and indexes, enabling WAL mode."""
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = self._connect()
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.executescript(_SCHEMA_SQL)
        finally:
            conn.close()

    def insert_event(
        self,
        event_id: str,
        order_id: str,
        payload_json: str,
        idempotency_key: str,
    ) -> tuple[EventRecord, bool]:
        """Insert a new pending event or return the existing row if event_id already exists.

        Returns (record, created).
        """
        now = self._clock()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                cur = conn.execute(
                    """
                    INSERT INTO events (
                        event_id, order_id, idempotency_key, payload_json, status,
                        attempts, next_attempt_at, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, 'pending', 0, ?, ?, ?)
                    """,
                    (event_id, order_id, idempotency_key, payload_json, now, now, now),
                )
                created = cur.rowcount == 1
            except sqlite3.IntegrityError:
                existing_row = conn.execute(
                    f"SELECT {_SELECT_COLUMNS} FROM events WHERE event_id = ?",
                    (event_id,),
                ).fetchone()
                if existing_row is None:
                    conn.execute("ROLLBACK")
                    raise
                conn.execute("COMMIT")
                return _row_to_record(existing_row), False

            row = conn.execute(
                f"SELECT {_SELECT_COLUMNS} FROM events WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            conn.execute("COMMIT")
            if row is None:
                raise RuntimeError(f"Inserted event {event_id} could not be read back")
            return _row_to_record(row), created
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def claim_next_event(self, lease_seconds: float) -> EventRecord | None:
        """Atomically claim the oldest due pending event for processing."""
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        now = self._clock()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            candidate = conn.execute(
                """
                SELECT event_id FROM events
                WHERE status = 'pending' AND next_attempt_at <= ?
                ORDER BY next_attempt_at ASC, created_at ASC
                LIMIT 1
                """,
                (now,),
            ).fetchone()
            if candidate is None:
                conn.execute("COMMIT")
                return None

            event_id = str(candidate["event_id"])
            conn.execute(
                """
                UPDATE events
                SET status = 'processing',
                    locked_at = ?,
                    attempts = attempts + 1,
                    lease_token = lease_token + 1,
                    updated_at = ?
                WHERE event_id = ? AND status = 'pending'
                """,
                (now, now, event_id),
            )
            row = conn.execute(
                f"SELECT {_SELECT_COLUMNS} FROM events WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            conn.execute("COMMIT")
            return _row_to_record(row) if row is not None else None
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def mark_completed(self, event_id: str, expected_lease_token: int, invoice_id: str) -> bool:
        """Mark a leased event completed if the monotonic lease token still matches."""
        now = self._clock()
        conn = self._connect()
        try:
            cur = conn.execute(
                """
                UPDATE events
                SET status = 'completed',
                    invoice_id = ?,
                    locked_at = NULL,
                    last_error = NULL,
                    updated_at = ?,
                    completed_at = ?
                WHERE event_id = ? AND status = 'processing' AND lease_token = ?
                """,
                (invoice_id, now, now, event_id, expected_lease_token),
            )
            return cur.rowcount == 1
        finally:
            conn.close()

    def schedule_retry(
        self,
        event_id: str,
        expected_lease_token: int,
        next_attempt_at: float,
        reason: str,
    ) -> bool:
        """Return a leased event to pending for retry if the lease token still matches."""
        now = self._clock()
        conn = self._connect()
        try:
            cur = conn.execute(
                """
                UPDATE events
                SET status = 'pending',
                    next_attempt_at = ?,
                    locked_at = NULL,
                    last_error = ?,
                    updated_at = ?
                WHERE event_id = ? AND status = 'processing' AND lease_token = ?
                """,
                (next_attempt_at, reason, now, event_id, expected_lease_token),
            )
            return cur.rowcount == 1
        finally:
            conn.close()

    def mark_failed(self, event_id: str, expected_lease_token: int, reason: str) -> bool:
        """Mark a leased event permanently failed if the lease token still matches."""
        now = self._clock()
        conn = self._connect()
        try:
            cur = conn.execute(
                """
                UPDATE events
                SET status = 'failed',
                    locked_at = NULL,
                    last_error = ?,
                    updated_at = ?
                WHERE event_id = ? AND status = 'processing' AND lease_token = ?
                """,
                (reason, now, event_id, expected_lease_token),
            )
            return cur.rowcount == 1
        finally:
            conn.close()

    def recover_stuck_events(self, lease_seconds: float, max_attempts: int = 5) -> int:
        """Recover processing events whose lease expired.

        Events below max_attempts return to pending; exhausted events become failed.
        """
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        now = self._clock()
        cutoff = now - lease_seconds
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            requeued = conn.execute(
                """
                UPDATE events
                SET status = 'pending',
                    locked_at = NULL,
                    next_attempt_at = ?,
                    last_error = 'recovered after expired processing lease',
                    updated_at = ?
                WHERE status = 'processing'
                  AND locked_at IS NOT NULL
                  AND locked_at <= ?
                  AND attempts < ?
                """,
                (now, now, cutoff, max_attempts),
            ).rowcount
            failed = conn.execute(
                """
                UPDATE events
                SET status = 'failed',
                    locked_at = NULL,
                    last_error = 'recovered after expired lease: max attempts reached',
                    updated_at = ?
                WHERE status = 'processing'
                  AND locked_at IS NOT NULL
                  AND locked_at <= ?
                  AND attempts >= ?
                """,
                (now, cutoff, max_attempts),
            ).rowcount
            conn.execute("COMMIT")
            return requeued + failed
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    def list_events(
        self,
        status: EventStatus | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[EventRecord]:
        """List stored events ordered newest first, with optional status filter."""
        conn = self._connect()
        try:
            if status is None:
                rows = conn.execute(
                    f"SELECT {_SELECT_COLUMNS} FROM events "
                    "ORDER BY created_at DESC LIMIT ? OFFSET ?",
                    (limit, offset),
                ).fetchall()
            else:
                rows = conn.execute(
                    f"""
                    SELECT {_SELECT_COLUMNS} FROM events
                    WHERE status = ?
                    ORDER BY created_at DESC
                    LIMIT ? OFFSET ?
                    """,
                    (status, limit, offset),
                ).fetchall()
            return [_row_to_record(row) for row in rows]
        finally:
            conn.close()

    def get_event(self, event_id: str) -> EventRecord | None:
        """Fetch a single event by event_id."""
        conn = self._connect()
        try:
            row = conn.execute(
                f"SELECT {_SELECT_COLUMNS} FROM events WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            return _row_to_record(row) if row is not None else None
        finally:
            conn.close()

    def reset_event_for_retry(self, event_id: str) -> EventRecord | None:
        """Move a failed event back to pending with a fresh retry budget.

        Preserves idempotency_key so retries cannot create duplicate invoices.
        """
        now = self._clock()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE events
                SET status = 'pending',
                    attempts = 0,
                    next_attempt_at = ?,
                    locked_at = NULL,
                    last_error = NULL,
                    updated_at = ?
                WHERE event_id = ? AND status = 'failed'
                """,
                (now, now, event_id),
            )
            if cur.rowcount == 0:
                conn.execute("COMMIT")
                return None
            row = conn.execute(
                f"SELECT {_SELECT_COLUMNS} FROM events WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            conn.execute("COMMIT")
            return _row_to_record(row) if row is not None else None
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()
