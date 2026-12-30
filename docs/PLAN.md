# Technical Plan: `order-sync`

## 1. Problem and Target User
Small and mid-sized e-commerce teams need a reliable bridge between a storefront that emits order webhooks and an invoicing API. Naive synchronous handlers drop orders during downstream outages, create duplicate invoices when webhooks are retried, or stall under load.

`order-sync` solves this with a minimal, self-contained Python 3.12+ service (tests run on Python 3.14):
- Validates incoming webhooks (HMAC-SHA256, replay window, streaming body size limit).
- Persists events durably in SQLite (WAL mode) before acknowledging with `202 Accepted`.
- Processes events asynchronously via a worker with exponential backoff, capped `Retry-After` handling, lease fencing, and crash recovery.
- Guarantees **at-least-once** delivery and prevents duplicate invoices using an `Idempotency-Key` header (never promising "exactly once").

**Target user:** Upwork clients and backend engineers evaluating reliable API integration, webhook verification, retry policies, and clean Python architecture.

## 2. Out of Scope
- External message brokers (Redis, RabbitMQ, Kafka) or distributed databases (PostgreSQL).
- Multi-tenant authentication, OAuth flows, or user accounts.
- Web dashboard / frontend UI.
- Real payment gateways, live storefront credentials, or production deployment manifests.
- Order edits/updates (service covers "order created" webhooks only, with one invoice per `order_id`).
- Exactly-once distributed transactions (explicitly out of scope; idempotency keys handle deduplication).
- Automatic TLS termination or reverse-proxy configuration.

## 3. Architecture Diagrams

### System Overview
```mermaid
flowchart LR
    Store["Storefront / Demo Sender"] -->|"POST /webhooks/orders<br/>HMAC + Timestamp"| API["FastAPI App (app.py)"]
    Admin["Operator / Admin Script"] -->|"GET /events<br/>POST /events/{id}/retry<br/>Bearer Token"| API
    Monitor["Health Probe"] -->|"GET /health"| API
    API -->|"Stream limit, Verify & Transform"| Sec["Security & Models"]
    API -->|"Insert Unique event_id"| DB[("SQLite WAL<br/>events table")]
    Worker["OrderWorker (worker.py)"] -->|"Recover Stuck & Claim (BEGIN IMMEDIATE)"| DB
    Worker -->|"POST /invoices<br/>Idempotency-Key"| Client["InvoiceClient (httpx)"]
    Client -->|"HTTP"| InvAPI["Invoicing API<br/>(or local demo server)"]
    Worker -->|"Fenced update: completed / pending / failed"| DB
```

### Main Flow with Temporary Failure and Retry
```mermaid
sequenceDiagram
    participant S as Storefront
    participant A as FastAPI App
    participant D as SQLite Store
    participant W as OrderWorker
    participant I as Invoicing API

    S->>A: POST /webhooks/orders (raw body, X-Order-Timestamp, X-Order-Signature)
    A->>A: Stream body up to max_body_bytes, check timestamp skew & HMAC-SHA256
    A->>D: INSERT event_id (UNIQUE) status=pending
    alt New event_id
        D-->>A: created=True
        A-->>S: 202 Accepted (event_id, status=pending)
    else Duplicate event_id
        D-->>A: created=False
        A-->>S: 202 Accepted (event_id, duplicate=True)
    end
    W->>D: BEGIN IMMEDIATE claim (next_attempt_at <= now) -> processing, attempts=1, lease_token=1
    W->>I: POST /invoices (Idempotency-Key: inv-{order_id})
    I-->>W: 429 Too Many Requests (Retry-After: 2)
    W->>D: Schedule retry WHERE status=processing AND lease_token=1 -> pending
    W->>D: Re-claim when next_attempt_at <= now -> processing, attempts=2, lease_token=2
    W->>I: POST /invoices (Idempotency-Key: inv-{order_id})
    I-->>W: 201 Created (invoice_id)
    W->>D: Mark completed WHERE status=processing AND lease_token=2 (invoice_id)
```

## 4. Modules and Key Signatures
Package root: `src/order_sync/`. Strict typing everywhere; no `Any`. I/O isolated to `storage.py`, `invoice_client.py`, `app.py`, `demo_invoice_api.py`, and `demo.py`.

| Module | Responsibility | Key Types & Signatures |
| --- | --- | --- |
| `config.py` | Load and validate env-only settings; fail fast if required secrets are missing. | `Settings` (frozen dataclass incl. `max_retry_after_seconds: float = 3600.0`); `load_settings(env: Mapping[str, str] \| None = None) -> Settings` |
| `models.py` | Pydantic v2 DTOs and pure order-to-invoice transform. | `EventStatus`, `OrderLineItem`, `OrderWebhookPayload`, `InvoiceRequest`, `InvoiceResponse`, `EventRecord`, `WebhookAcceptedResponse`, `EventListResponse`, `RetryResponse`, `HealthResponse`; `transform_order_to_invoice(payload: OrderWebhookPayload) -> InvoiceRequest` |
| `security.py` | HMAC-SHA256 verification, replay check, signing helper, constant-time bearer check. | `compute_signature(secret: str, timestamp: int, raw_body: bytes) -> str`; `verify_webhook_signature(secret: str, timestamp_header: str \| None, signature_header: str \| None, raw_body: bytes, now: float, max_skew_seconds: int) -> None`; `verify_admin_token(expected_token: str, authorization_header: str \| None) -> bool` |
| `storage.py` | SQLite WAL persistence (connection per operation, `busy_timeout=5000`, `isolation_level=None`), atomic claiming, fenced transitions, crash recovery. | `EventStore(db_path: str \| Path, clock: Callable[[], float] = time.time)`: `init_schema() -> None`, `insert_event(event_id: str, order_id: str, payload_json: str, idempotency_key: str) -> tuple[EventRecord, bool]`, `claim_next_event(lease_seconds: float) -> EventRecord \| None`, `mark_completed(event_id: str, lease_token: int, invoice_id: str) -> bool`, `schedule_retry(event_id: str, lease_token: int, next_attempt_at: float, reason: str) -> bool`, `mark_failed(event_id: str, lease_token: int, reason: str) -> bool`, `recover_stuck_events(lease_seconds: float) -> int`, `list_events(status: EventStatus \| None = None, limit: int = 50, offset: int = 0) -> list[EventRecord]`, `get_event(event_id: str) -> EventRecord \| None`, `reset_event_for_retry(event_id: str) -> EventRecord \| None` |
| `invoice_client.py` | HTTP client using `httpx.Client`, `Idempotency-Key`, error classification, `Retry-After` parsing, explicit `close()`. | `TemporaryInvoiceError(reason: str, retry_after: float \| None = None)`; `PermanentInvoiceError(reason: str)`; `parse_retry_after(value: str \| None, now: float) -> float \| None`; `InvoiceClient(base_url: str, api_key: str, timeout_seconds: float, transport: httpx.BaseTransport \| None = None, clock: Callable[[], float] = time.time)`: `create_invoice(request: InvoiceRequest, idempotency_key: str) -> InvoiceResponse`, `close() -> None` |
| `worker.py` | Capped backoff calculation, single-event processing with fencing, stuck-event recovery, interruptible loop runner. | `compute_backoff_seconds(attempt: int, base_seconds: float, max_seconds: float, retry_after: float \| None = None, max_retry_after_seconds: float = 3600.0) -> float`; `OrderWorker(store: EventStore, client: InvoiceClient, settings: Settings, clock: Callable[[], float] = time.time, sleep: Callable[[float], None] = time.sleep)`: `recover_stuck() -> int`, `process_one() -> bool`, `run_forever(stop_event: threading.Event) -> None` |
| `app.py` | FastAPI app factory, `lifespan` startup/teardown, routes, streaming body guard, safe logging. | `create_app(settings: Settings, store: EventStore \| None = None, client: InvoiceClient \| None = None, start_worker: bool = True, clock: Callable[[], float] = time.time) -> FastAPI` |
| `demo_invoice_api.py` | Local fake invoicing API: fails transiently on first N calls, deduplicates by `Idempotency-Key`, returns `400` on invalid orders (e.g., `order_id` starting with `BAD-`). | `create_demo_invoice_app(fail_first_n: int = 2) -> FastAPI` |
| `demo.py` | Runs fake invoice API + `order-sync` on `127.0.0.1:0` (ephemeral ports), sends fictional orders (incl. duplicates and one permanent `400`), shuts down both servers in `finally`, prints real results. | `run_demo() -> int`; `python -m order_sync.demo` |

## 5. Data Model (SQLite, WAL mode)
Single table `events` with indexes for worker polling and status listing:

```sql
CREATE TABLE IF NOT EXISTS events (
    event_id        TEXT PRIMARY KEY,
    order_id        TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    payload_json    TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('pending', 'processing', 'completed', 'failed')),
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
```

- **Connection & concurrency:** `EventStore` opens a short-lived `sqlite3.Connection` per operation (`isolation_level=None`, `PRAGMA busy_timeout=5000`) and closes it in `finally`, avoiding cross-thread sharing between FastAPI handlers and the worker thread. `init_schema()` enables `PRAGMA journal_mode=WAL` once at startup.
- **State lifecycle:** `pending` -> `processing` -> (`completed` | `pending` for retry | `failed`).
- **Admin retry:** `failed` -> `pending` atomically (`WHERE event_id = ? AND status = 'failed'`), resetting `attempts = 0`, `next_attempt_at = now`, `locked_at = NULL`, `last_error = NULL`, while preserving `idempotency_key` (so retries remain duplicate-safe) and `lease_token` (so stale workers cannot collide with new leases).
- **Idempotency key:** `f"inv-{order_id}"` derived deterministically from `order_id`. Only `event_id` has a `UNIQUE` constraint so multiple distinct events for the same `order_id` can be stored and deduplicated by the invoicing API to the same `invoice_id`.
- **Atomic claim:** Explicit `BEGIN IMMEDIATE` transaction selects one `pending` row with `next_attempt_at <= now` ordered by `next_attempt_at, created_at`, updates `status='processing'`, `locked_at=now`, `attempts=attempts+1`, `lease_token=lease_token+1`, and commits.
- **Lease fencing:** `mark_completed`, `schedule_retry`, and `mark_failed` require `WHERE event_id = ? AND status = 'processing' AND lease_token = ?`. If `rowcount == 0`, the method returns `False` and the worker logs a stale-lease warning without overwriting the newer state.

## 6. Error Handling
- **Webhook ingestion (`POST /webhooks/orders`):**
  - Body exceeds `max_body_bytes` (default `65536`): `413 Payload Too Large` before parsing JSON.
  - Missing/malformed timestamp or skew > `max_timestamp_skew_seconds` (default `300`): `401 Unauthorized`.
  - Missing/invalid HMAC-SHA256 signature: `401 Unauthorized`.
  - Malformed JSON or schema validation failure: `422 Unprocessable Entity` (or `400` for invalid UTF-8/JSON).
  - Duplicate `event_id`: `202 Accepted` with `duplicate: true` (no re-insert, no duplicate processing).
- **Temporary invoice errors** (`httpx.TimeoutException`, `httpx.TransportError`, HTTP `429`, HTTP `5xx`):
  - If `attempts < max_attempts` (default `5`): compute `backoff = min(max_backoff_seconds, base_backoff_seconds * 2^(attempts-1))`. When `Retry-After` is present, cap the total delay with `delay = min(max_retry_after_seconds, max(retry_after, backoff))`; otherwise `delay = backoff`. Schedule retry with `next_attempt_at = now + delay`.
  - If `attempts >= max_attempts`: mark `failed` with sanitized reason (e.g., `max attempts reached: HTTP 503`).
- **Permanent invoice errors** (HTTP `4xx` except `429`, or unexpected invalid stored payload):
  - Mark `failed` immediately with only the HTTP status code and a short internal reason (upstream response bodies are not stored or logged). No retries.
- **Crash recovery:**
  - On worker startup and periodically in the loop, `recover_stuck_events(lease_seconds)` resets rows where `status='processing'` and `locked_at <= now - lease_seconds` back to `pending` (if `attempts < max_attempts`) or `failed` (if exhausted), recording the recovery reason.
- **Graceful shutdown:**
  - `OrderWorker.run_forever(stop_event)` sleeps via `stop_event.wait(poll_interval)` so it exits promptly on shutdown.
  - FastAPI `lifespan` starts the worker thread (when `start_worker=True`) and on shutdown sets `stop_event`, calls `worker_thread.join(timeout=5.0)`, and calls `invoice_client.close()` on the client it owns.

## 7. Security
- **HMAC-SHA256 over raw bytes:** Canonical signing input is `f"{timestamp}.".encode("utf-8") + raw_body`. Header `X-Order-Signature` uses `sha256=<hex>`; compared with `hmac.compare_digest`.
- **Replay protection:** `X-Order-Timestamp` (Unix seconds) must be within `±max_timestamp_skew_seconds` of injected `clock()`.
- **Streaming body size limit:** Do **not** call `await request.body()`. Fast-reject oversized `Content-Length` headers, then read via `request.stream()` summing chunk bytes and returning `413` immediately when the total exceeds `max_body_bytes` (protects against chunked or misleading `Content-Length` requests).
- **Secrets from env only:** `ORDER_SYNC_WEBHOOK_SECRET`, `ORDER_SYNC_ADMIN_TOKEN`, `ORDER_SYNC_INVOICE_API_KEY`, and `ORDER_SYNC_INVOICE_API_URL` are required; `load_settings()` raises `ValueError` at startup if any is missing or blank.
- **Admin protection:** `GET /events` and `POST /events/{event_id}/retry` require `Authorization: Bearer <ORDER_SYNC_ADMIN_TOKEN>` validated with `hmac.compare_digest`. `GET /health` is unauthenticated.
- **Safe logging:** Never log secrets, auth headers, signature values, or full request/order bodies. Log only `event_id`, `order_id`, status transitions, attempt count, HTTP status code, and short error reasons.
- **No external exposure in demo:** Demo binds strictly to `127.0.0.1:0` using fictional data and ephemeral runtime secrets.

## 8. Test Plan by Milestone (Offline, Fast, < 30 s)

### M1: Models, Storage, Signature, Webhook
- `test_config_and_security.py`:
  - Happy: valid env loads `Settings`; valid signature passes; admin token matches.
  - Edge: timestamp at exact skew boundary passes; `sha256=` prefix required; empty/whitespace env var treated as missing.
  - Error: missing required secret fails startup; tampered body, wrong secret, expired/future/non-integer timestamp fail; wrong/missing bearer token returns `False`.
- `test_storage.py`:
  - Happy: schema initializes in WAL mode; `insert_event` stores `pending`; `get_event` and `list_events` return typed `EventRecord`.
  - Edge: duplicate `event_id` returns `(existing, False)` without overwriting payload; pagination and status filter work; `next_attempt_at == now` is claimed while `> now` is skipped; `locked_at == now - lease_seconds` is recovered while newer lock is skipped; `reset_event_for_retry` resets `attempts = 0` and keeps `idempotency_key`.
  - Concurrency & fencing: two threads calling `claim_next_event` on the same event yield exactly one winner; `mark_completed`, `schedule_retry`, and `mark_failed` return `False` and do not modify the row when `lease_token` is stale.
  - Error: invalid status rejected by SQLite `CHECK` constraint.
- `test_webhook_api.py`:
  - Happy: valid signed `POST /webhooks/orders` returns `202` and persists event; `GET /health` returns `200` without auth.
  - Edge: duplicate `event_id` returns `202` with `duplicate=True`; body at exact size limit accepted.
  - Error: missing/bad signature -> `401`; stale timestamp -> `401`; oversized body with `Content-Length` -> `413`; oversized streamed body without `Content-Length` -> `413`; invalid JSON/schema -> `400`/`422`; secret and raw body absent from captured logs.

### M2: Invoice Client, Worker, Retries, Recovery
- `test_invoice_client.py` (uses `httpx.MockTransport`, zero network):
  - Happy: `201` returns `InvoiceResponse`, sends `Idempotency-Key` and API key header; `close()` closes underlying `httpx.Client`.
  - Edge: `Retry-After` parsed as integer seconds and HTTP-date; invalid `Retry-After` ignored safely.
  - Error: `429`, `500`, `503`, timeout, and transport error raise `TemporaryInvoiceError`; `400`, `404`, `422` raise `PermanentInvoiceError`.
- `test_worker.py` (injectable `clock` and `sleep`):
  - Happy: claims `pending` event, calls client with `event.idempotency_key` (`inv-{order_id}` from ingestion), marks `completed` with `invoice_id`; `run_forever` stops promptly when `stop_event` is set.
  - Edge: exponential backoff respects `max_backoff_seconds`; `Retry-After` overrides smaller backoff and is capped at `max_retry_after_seconds`; `process_one()` returns `False` when queue empty or event not yet due.
  - Error: temporary error retries until `max_attempts` then marks `failed`; permanent error marks `failed` immediately on attempt 1; stuck `processing` event beyond lease is recovered by `recover_stuck()` (to `pending` or `failed` if exhausted); stale worker whose lease was reclaimed cannot overwrite the new lease's status; corrupted `payload_json` marks `failed` without crashing worker.

### M3: Admin API, End-to-End Demo, Final README
- `test_admin_api.py`:
  - Happy: `GET /events` returns events (with status filter and pagination); `POST /events/{event_id}/retry` moves `failed` event back to `pending`, resets `attempts` to `0`, and preserves `idempotency_key`.
  - Edge: retrying an already `completed` or `pending` event returns `409 Conflict`; a retried event that previously hit `max_attempts` gets a full retry budget on subsequent transient errors.
  - Error: missing/invalid admin token -> `401` on both admin endpoints; unknown `event_id` -> `404`.
- `test_demo.py`:
  - Happy: `create_demo_invoice_app` returns transient failure on first N calls, deduplicates repeated `Idempotency-Key`, returns `201` after recovery; end-to-end demo binds ephemeral ports (`127.0.0.1:0`), shuts down cleanly, and reports real counts (unique invoices created, duplicate deduplicated, permanent failure recorded via `BAD-` order trigger).
  - Error: demo invoice API rejects `BAD-` order IDs or invalid payloads with `400`.

## 9. Milestones and Exact File List

### M1: Models, Storage, Signature, Webhook
- `pyproject.toml` (package metadata, deps: `fastapi`, `uvicorn`, `httpx`, `pydantic`; dev: `pytest`, `ruff`; strict ruff/pytest config)
- `src/order_sync/__init__.py`
- `src/order_sync/config.py`
- `src/order_sync/models.py`
- `src/order_sync/security.py`
- `src/order_sync/storage.py`
- `src/order_sync/app.py` (M1 scope: `GET /health`, `POST /webhooks/orders` with streaming limit)
- `tests/conftest.py`
- `tests/test_config_and_security.py`
- `tests/test_storage.py`
- `tests/test_webhook_api.py`

### M2: Invoice Client, Worker, Retries, Recovery
- `src/order_sync/invoice_client.py`
- `src/order_sync/worker.py`
- `src/order_sync/app.py` (add `lifespan` for optional worker thread startup and clean shutdown)
- `tests/test_invoice_client.py`
- `tests/test_worker.py`

### M3: Admin API, End-to-End Demo, Final README
- `src/order_sync/app.py` (add `GET /events`, `POST /events/{event_id}/retry` with bearer auth)
- `src/order_sync/demo_invoice_api.py`
- `src/order_sync/demo.py`
- `tests/test_admin_api.py`
- `tests/test_demo.py`
- `README.md` (states fictional data, explains at-least-once + idempotency key without claiming exactly-once, env vars, run/demo/test commands, real verified demo output only)

## 10. Decisions
- **Connection per operation vs. `threading.local()`:** Chosen short-lived connection per operation with `busy_timeout=5000` and `isolation_level=None` so FastAPI worker threads never leak SQLite handles on exit and every write uses explicit transactions.
- **Retry budget on manual retry:** `reset_event_for_retry` resets `attempts = 0` so operators can give a failed event a fresh retry budget while preserving `idempotency_key` to prevent duplicate invoices.
- **Fencing key:** Uses a dedicated monotonic `lease_token` column (`WHERE event_id = ? AND status = 'processing' AND lease_token = ?`) that increments on every claim and is never reset by `reset_event_for_retry`, so a delayed worker cannot overwrite a new lease after `attempts` is reset to `0`.
- **Capped `Retry-After`:** Bounded by `max_retry_after_seconds` (default `3600.0`) so a misbehaving upstream clock or header cannot stall an event for days.
- **Explicit `4xx` demo trigger:** `demo_invoice_api.py` rejects `order_id` starting with `BAD-` with HTTP `400`, keeping permanent-failure testing deterministic and self-contained.
