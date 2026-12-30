# order-sync

Reliable order webhook ingestion and invoicing service built with Python 3.12+, FastAPI, httpx, Pydantic, and SQLite (WAL mode).

Storefronts send signed order webhooks. `order-sync` verifies the request, persists the event in SQLite before acknowledging with `202 Accepted`, transforms it into an invoice request, and delivers it asynchronously to an invoicing API with retries and idempotency keys.

> **Fictional data notice:** All orders, SKUs, customer emails (`@example.test`), and invoice IDs used in the demo and tests are fictional.

## What It Solves

Naive synchronous webhook handlers drop orders during downstream outages, stall under load, or create duplicate invoices when webhooks are retried. `order-sync` decouples ingestion from delivery:

- Verifies HMAC-SHA256 signatures over raw request bytes using `hmac.compare_digest`.
- Rejects stale or future timestamps outside the replay window and enforces a streaming body size limit (`413`).
- Stores events durably in SQLite (`UNIQUE` `event_id`) before responding `202`.
- Processes events on a background worker with exponential backoff, capped `Retry-After` handling, lease fencing, and crash recovery.
- Exposes token-protected admin endpoints (`GET /events`, `POST /events/{event_id}/retry`) and an unauthenticated `GET /health` endpoint.

## Demo in 3 Commands

```bash
python -m venv .venv
.venv/bin/pip install -e ".[dev]"   # Windows: .venv\Scripts\pip install -e ".[dev]"
python -m order_sync.demo           # Or: order-sync-demo
```

The demo starts a local fake invoicing API (configured to return `503` with `Retry-After: 1` on the first 2 valid requests and `400` for `order_id` values starting with `BAD-`) and the `order-sync` service on `127.0.0.1` ephemeral ports with temporary runtime secrets and a temporary SQLite database. It sends fictional webhooks including one duplicate `event_id`, one second event with a different `event_id` for the same `order_id` (`ORD-1001`), and one invalid `BAD-` order, polls until all events settle, shuts down both servers cleanly, and prints the real observed counts:

- duplicate webhooks deduplicated
- completed and failed events (with attempts, invoice IDs, and error reasons)
- unique invoices created, invoice API duplicate hits, transient `503`s returned, and permanent `400`s returned

## Architecture

```mermaid
flowchart LR
    Store["Storefront / Demo Sender"] -->|"POST /webhooks/orders<br/>HMAC + Timestamp"| API["FastAPI App (app.py)"]
    Admin["Operator"] -->|"GET /events<br/>POST /events/{id}/retry<br/>Bearer Token"| API
    Monitor["Health Probe"] -->|"GET /health"| API
    API -->|"Stream limit, Verify & Transform"| Sec["Security & Models"]
    API -->|"Insert Unique event_id"| DB[("SQLite WAL<br/>events table")]
    Worker["OrderWorker (worker.py)"] -->|"Recover Stuck & Claim"| DB
    Worker -->|"POST /invoices<br/>Idempotency-Key"| Client["InvoiceClient (httpx)"]
    Client -->|"HTTP"| InvAPI["Invoicing API"]
    Worker -->|"Fenced update"| DB
```

## How It Works

### At-Least-Once Delivery (Not "Exactly Once")

`order-sync` provides **at-least-once** delivery to the invoicing API. It does not claim distributed "exactly once" execution: if the worker crashes after the invoicing API creates an invoice but before SQLite marks the event `completed`, the lease expires and the event is delivered again. Duplicate invoices are prevented by sending a deterministic `Idempotency-Key: inv-{order_id}` header derived from the order ID on every attempt so both retries and distinct webhook events for the same order receive the original invoice instead of creating a second one.

This service covers **order created** webhooks only; order edits/updates are out of scope.

### Security & Verification

- **Signature:** `X-Order-Signature: sha256=<hex>` computed over `f"{timestamp}.".encode("utf-8") + raw_body`.
- **Replay protection:** `X-Order-Timestamp` (Unix seconds) must fall within `±ORDER_SYNC_MAX_TIMESTAMP_SKEW_SECONDS` (default `300`).
- **Body limit:** Streams chunks and aborts with `413` as soon as total bytes exceed `ORDER_SYNC_MAX_BODY_BYTES` (default `65536`), protecting against misleading or missing `Content-Length`.
- **Admin auth:** `GET /events` and `POST /events/{event_id}/retry` require `Authorization: Bearer <ORDER_SYNC_ADMIN_TOKEN>`, checked with `hmac.compare_digest`.
- **Safe logging:** Secrets, auth headers, signature values, and full request bodies are not logged.

### Retries, Recovery, and Fencing

- **Temporary errors** (timeout, transport error, `429`, `5xx`): retried up to `ORDER_SYNC_MAX_ATTEMPTS` with exponential backoff (`base * 2^(attempt - 1)` capped at `max_backoff_seconds`). When `Retry-After` is present (delta-seconds or HTTP-date), the delay is `min(max_retry_after_seconds, max(retry_after, backoff))`.
- **Permanent errors** (`4xx` except `429`, invalid stored payload): marked `failed` immediately with only the HTTP status code and a short internal reason (upstream response bodies are not stored or logged).
- **Crash recovery:** `recover_stuck_events` resets `processing` rows whose lease expired (`locked_at <= now - lease_seconds`) back to `pending` (or `failed` if attempts are exhausted).
- **Lease fencing:** Updates to `completed`, `pending`, or `failed` require `WHERE event_id = ? AND status = 'processing' AND lease_token = ?` so a stalled worker cannot overwrite a newer claim. `lease_token` is monotonic and is not reset on manual retry.
- **Manual retry:** `POST /events/{event_id}/retry` moves a `failed` event back to `pending`, resets `attempts` to `0` for a fresh retry budget, and keeps the same `idempotency_key`. Non-failed events return `409 Conflict`.

## Configuration (Environment Variables)

Startup fails with `ValueError` if any required variable is missing or blank.

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `ORDER_SYNC_WEBHOOK_SECRET` | Yes | - | Shared secret for HMAC-SHA256 webhook verification |
| `ORDER_SYNC_ADMIN_TOKEN` | Yes | - | Bearer token for `GET /events` and `POST /events/{id}/retry` |
| `ORDER_SYNC_INVOICE_API_URL` | Yes | - | Base URL of the downstream invoicing API |
| `ORDER_SYNC_INVOICE_API_KEY` | Yes | - | Bearer API key sent to the invoicing API |
| `ORDER_SYNC_DB_PATH` | No | `order_sync.db` | SQLite database file path |
| `ORDER_SYNC_MAX_BODY_BYTES` | No | `65536` | Maximum webhook request body size |
| `ORDER_SYNC_MAX_TIMESTAMP_SKEW_SECONDS` | No | `300` | Allowed clock skew for `X-Order-Timestamp` |
| `ORDER_SYNC_MAX_ATTEMPTS` | No | `5` | Maximum delivery attempts before marking `failed` |
| `ORDER_SYNC_BASE_BACKOFF_SECONDS` | No | `1.0` | Initial exponential backoff delay |
| `ORDER_SYNC_MAX_BACKOFF_SECONDS` | No | `60.0` | Maximum exponential backoff delay |
| `ORDER_SYNC_MAX_RETRY_AFTER_SECONDS` | No | `3600.0` | Upper cap applied to `Retry-After` delays |
| `ORDER_SYNC_LEASE_SECONDS` | No | `30.0` | Processing lease duration before recovery |
| `ORDER_SYNC_POLL_INTERVAL_SECONDS` | No | `0.5` | Worker sleep interval when queue is idle |
| `ORDER_SYNC_REQUEST_TIMEOUT_SECONDS` | No | `5.0` | HTTP timeout for invoicing API requests |

## Real Limits

- **Single-node SQLite:** Designed for one service instance writing to a local WAL database, not multi-region or high-write distributed deployments.
- **No external broker:** Polling is handled in-process on a background thread.
- **Downstream idempotency required:** Preventing duplicate invoices depends on the invoicing API honoring the `Idempotency-Key` header.
- **Order edits out of scope:** This service models "order created" webhooks with one invoice per `order_id`. Updating or amending existing orders is out of scope.
- **No TLS termination or web UI:** Run behind a reverse proxy for HTTPS; admin inspection is HTTP/JSON only.

## Tests & Linting

All tests run offline (using `httpx.MockTransport` and `127.0.0.1` ephemeral ports in the demo test) with injectable clocks. The package targets Python `>=3.12`; tests were run on Python 3.14.

```bash
ruff check src tests
pytest
```
