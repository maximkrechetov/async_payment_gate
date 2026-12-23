# Asynchronous payment processing service

The service accepts payment requests, records events in a transactional outbox, processes payments through a gateway emulator, and sends webhook notifications. It uses FastAPI, Pydantic, async SQLAlchemy, PostgreSQL, RabbitMQ with FastStream, Alembic, Docker Compose, and uv.

## Architecture

| Process | Command | Role |
|---|---|---|
| `api` | `uvicorn app.main:app` | HTTP and database access independent of RabbitMQ |
| `outbox` | `python -m app.outbox_worker` | Publishes queued events with retries |
| `consumer` | `faststream run app.consumer:app` | Runs the emulator and commits the outcome with any eligible webhook job |
| `webhook-worker` | `python -m app.webhook_worker` | Delivers durable webhook jobs |
| `migrate` | `alembic upgrade head` | One-shot schema migration |

See the [architecture overview](docs/architecture/overview.md) for the data flow.

## Quick start

```bash
test -f .env || cp .env.example .env
docker compose --profile demo up -d --build --scale webhook-worker=0
docker compose --profile demo logs -f api outbox consumer webhook
```

Start the worker in a separate terminal using the [explicit demo receiver pin](docs/development/local-setup.md#demo-worker). The examples below require this step. With default settings the worker rejects the private demo destination permanently on its first reservation.

- Swagger: <http://localhost:8000/docs> (choose Authorize and enter `X-API-Key`).
- RabbitMQ UI: <http://localhost:15672> (`app` / `app`).
- The demo webhook receiver is reachable from Compose at `http://webhook:9000`, with `/hook`, `/flaky`, and `/fail`.

Stop the stack with `docker compose down`. Removing volumes with `docker compose down -v` requires explicit approval.

### Local development

Copy `.env.example` to `.env` if needed. Start the database and broker, apply migrations to the local development database, then start the application processes in separate terminals.

```bash
uv sync --locked
docker compose up -d db rabbitmq
uv run alembic upgrade head
uv run uvicorn app.main:app --reload
uv run python -m app.outbox_worker
uv run faststream run app.consumer:app
uv run python -m app.webhook_worker
```

Use Docker or WSL for the relay on Windows. Set a webhook URL reachable from the webhook worker. See [local setup](docs/development/local-setup.md).

```bash
curl -s http://localhost:8000/health/live
curl -s http://localhost:8000/health/ready
```

## Configuration

Settings are independent `BaseSettings` sections with their own prefixes. See `.env.example` and the [configuration reference](docs/operations/configuration.md) for defaults. The migration container only needs `POSTGRES_*` settings. Demo credentials are for local use.

## API

Payment endpoints require `X-API-Key`. Creating a payment also requires `Idempotency-Key`. Both health endpoints are unauthenticated.

### Create a payment

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: super-secret-key" \
  -H "Idempotency-Key: order-1" \
  -H "Content-Type: application/json" \
  -d '{"amount":"199.90","currency":"RUB","description":"Order #1","metadata":{"order_id":1},"webhook_url":"http://webhook:9000/hook"}'
```

```
HTTP/1.1 202 Accepted

{"payment_id":"6f1c…","status":"pending","created_at":"2026-11-16T12:00:00Z"}
```

PowerShell equivalent:

```powershell
$body = @{
    amount      = "199.90"
    currency    = "RUB"
    description = "Order #1"
    metadata    = @{ order_id = 1 }
    webhook_url = "http://webhook:9000/hook"
} | ConvertTo-Json

Invoke-RestMethod -Method Post -Uri http://localhost:8000/api/v1/payments `
  -Headers @{ "X-API-Key" = "super-secret-key"; "Idempotency-Key" = "order-1" } `
  -ContentType "application/json" -Body $body
```

### Replay a request

Retry a timed-out request with the same `Idempotency-Key` and equivalent payment details. The API returns HTTP `202`, the original payment ID, creation time, current status and `X-Idempotent-Replay: true`.

**Breaking change in v1.** Reusing a key with different valid payment details now returns `409` without the replay header. For example, changing the amount or webhook URL for `order-1` returns the following response.

```json
{"detail":"Idempotency key already used with a different request"}
```

Neither outcome changes the original payment or creates another outbox event. Reconcile the original order before using a new key. Retrying automatically with a new key can create a duplicate payment. See [request equivalence](docs/domain/idempotency.md).

### Get a payment

```bash
payment_id='00000000-0000-4000-8000-000000000001' # Replace with the ID from the create response
curl -s "http://localhost:8000/api/v1/payments/$payment_id" \
  -H "X-API-Key: super-secret-key" | jq
```

```json
{
  "id": "6f1c…",
  "amount": "199.90",
  "currency": "RUB",
  "description": "Order #1",
  "metadata": {"order_id": 1},
  "status": "succeeded",
  "idempotency_key": "order-1",
  "webhook_url": "http://webhook:9000/hook",
  "created_at": "2026-11-16T12:00:00Z",
  "processed_at": "2026-11-16T12:00:04Z",
  "error": null,
  "webhook_status": "delivered",
  "webhook_attempts": 1
}
```

| Scenario | Response |
|---|---|
| New payment | `202` with `payment_id`, `status`, and `created_at` |
| Equivalent replay | `202`, original `payment_id`, `X-Idempotent-Replay: true` |
| Same key with different valid details | `409`, no replay header |
| Missing or invalid `X-API-Key` | `401` |
| Missing `Idempotency-Key` or invalid body | `422` |
| Payment not found | `404` |

Amounts are serialized as strings and stored as `NUMERIC(18,2)`. Currencies (`RUB`, `USD`, `EUR`) and payment statuses (`pending`, `succeeded`, `failed`) use PostgreSQL enums.

## Webhook

Before upgrading, follow the [worker drain and rollout procedure](docs/architecture/webhook-delivery.md). The enforcing worker requires migration `0003_webhook_destination_policy` and the locked `httpcore==1.0.9` backend. Keep delivery paused during rollback unless an enforcing worker is available.

The worker permits global unicast HTTP/80 and HTTPS/443 by default. It checks every resolved address before connecting, rejects URL credentials and mixed DNS answers, disables redirects and implicit proxies, and verifies HTTPS certificates. The API still accepts syntactically valid URLs. A blocked destination consumes one reservation and ends delivery immediately. See [configuration](docs/operations/configuration.md#worker-destination-policy).

After a normal gateway outcome, the webhook worker checks the stored `webhook_url` on each reservation and sends a `POST` only if the destination passes.

```json
{"payment_id":"6f1c…","status":"succeeded","amount":"199.90","currency":"RUB",
 "idempotency_key":"order-1","processed_at":"2026-11-16T12:00:04Z"}
```

| Header | Value |
|---|---|
| `Content-Type` | `application/json` |
| `X-Payment-Id` | Payment ID |
| `X-Signature` | `sha256=<HMAC-SHA256(WEBHOOK_SECRET, raw_body)>` |

Verify the signature against the exact HTTP request bytes.

```python
import hashlib
import hmac


def verify_signature(secret: str, raw_body: bytes, signature_header: str) -> bool:
    expected = hmac.new(secret.encode(), raw_body, hashlib.sha256).hexdigest()
    received = signature_header.removeprefix("sha256=")
    return hmac.compare_digest(expected, received)
```

A `2xx` response completes delivery once the worker persists the result. The default budget is three reservations with minimum retry delays of 1s and 2s (`WEBHOOK_MAX_ATTEMPTS`, `WEBHOOK_BASE_DELAY`). For new jobs, `webhook_attempts` counts durable reservations, including a slot spent before POST if the worker crashes. A `failed` webhook means delivery ended without durable confirmation after exhaustion, policy rejection or definitive absence of address records. The receiver may still have processed a request. Receivers should deduplicate by payment ID. See [webhook delivery](docs/architecture/webhook-delivery.md).

## Delivery semantics

`POST /api/v1/payments` writes the payment and outbox event in one transaction. The relay locks eligible rows with `FOR UPDATE SKIP LOCKED`. It publishes persistent, mandatory messages and requires a correlated positive publisher ACK with return handling before committing PUBLISHED. A 312 no-route return takes precedence over a trailing ACK. Unknown results can include partial delivery. Cancellation, lost replies and rollback can cause duplicates. Publisher confirmation cannot establish consumer processing or exactly-once delivery.

The relay quarantines an event at OUTBOX_MAX_FAILURES committed failures (default 20). Broker restoration alone leaves it parked. Payment status is unchanged. Authorized operators can inspect inventory with `uv run --locked python -m scripts.outbox_admin count` and `uv run --locked python -m scripts.outbox_admin list`. Follow [single-event recovery and forward repair](docs/operations/troubleshooting.md) before redrive or upgrade. Migration 0004 refuses downgrade. Publication and cleanup can block indefinitely. See [publication outcomes](docs/decisions/ADR-0010-confirmed-outbox-publication-outcomes.md).

- **HTTP.** A database uniqueness constraint protects `idempotency_key`. Concurrent requests with the same key resolve against the committed payment. Equivalent requests replay its current status and conflicting requests receive `409`.
- **Consumer.** A PostgreSQL row lock serializes processing for a payment through the emulator call and outcome commit. A terminal delivery skips processing. Loss of the transaction can allow another emulator call, including overlap if the previous call is still running. See [TD-001](docs/engineering/known-limitations.md).
- Eligible new payments commit durable webhook work with the payment outcome. The webhook worker recovers due work independently of terminal payment redelivery.

For rollout and rollback, stop accepting deliveries with the outgoing consumer version and drain its active handlers before starting the replacement version. See [ADR-0004](docs/decisions/ADR-0004-payment-concurrency.md) for accepted recovery limits and the isolated load profile.

### Retry and DLQ

Only a committed nonfinal gateway outage advances the logical attempt. Defaults are three logical attempts and delays of 2s and 4s (`RETRY_MAX_ATTEMPTS`, `RETRY_BASE_DELAY`). Infrastructure and unknown processing failures preserve the number and use up to three additional retries per delivery branch with minimum delays of 2s, 4s and 8s. A pending payment can repeat a call. A final gateway outage commits `failed` before rejection. Infrastructure exhaustion leaves the payment outcome intact. If rollback and session invalidation both fail, the delivery stays unacknowledged until channel or connection closure. See [messaging](docs/architecture/messaging.md) for recovery limits.

A business decline stores a terminal `failed` outcome and triggers a webhook without scheduling an application-level payment retry. The emulator defaults to a 2–5 second delay and a 10% business decline rate.

## Demo scenarios

| Scenario | Input or action | Expected behavior |
|---|---|---|
| Success | `"metadata":{"force":"succeed"}` | `succeeded`, webhook attempted |
| Gateway decline | `"metadata":{"force":"decline"}` | `failed`, webhook attempted |
| Technical failure | `"metadata":{"force":"crash"}` | Three logical attempts with default delays of 2s and 4s, then `failed` and rejection to DLQ |
| Webhook retries | `"webhook_url":"http://webhook:9000/flaky"` | 500 → 500 → 200 for a new payment ID, `webhook_attempts=3` |
| Unavailable webhook | `"webhook_url":"http://webhook:9000/fail"` | Payment processed, `webhook_status=failed` |
| Broker offline | `docker compose stop rabbitmq` | API returns 202 and the outbox accumulates events |

Successful payment:

```bash
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: super-secret-key" -H "Idempotency-Key: ok-1" \
  -H 'Content-Type: application/json' \
  -d '{"amount":"100.00","currency":"RUB","metadata":{"force":"succeed"},"webhook_url":"http://webhook:9000/hook"}'
```

Forced gateway decline:

```bash
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: super-secret-key" -H "Idempotency-Key: dec-1" \
  -H 'Content-Type: application/json' \
  -d '{"amount":"100.00","currency":"USD","metadata":{"force":"decline"},"webhook_url":"http://webhook:9000/hook"}'
```

Forced technical failure:

```bash
curl -s -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: super-secret-key" -H "Idempotency-Key: crash-1" \
  -H 'Content-Type: application/json' \
  -d '{"amount":"100.00","currency":"EUR","metadata":{"force":"crash"},"webhook_url":"http://webhook:9000/hook"}'
```

### Inspect state

```bash
# Outbox event states
docker compose exec db psql -U app -d payments \
  -c "SELECT status, count(*) FROM outbox GROUP BY 1;"

# Queue depths
docker compose exec rabbitmq rabbitmqctl list_queues name messages

# Consumer logs and retry timing
docker compose logs -f consumer
```

For `crash-1`, inspect consumer logs for retry timing. Inspect `payments.dlq` in the RabbitMQ UI for messages rejected without requeue.

## Migrations

Alembic uses asyncpg. The one-shot `migrate` container has `restart: "no"`. Compose starts `api`, `outbox`, `consumer` and `webhook-worker` after it completes successfully.

```bash
# Generate a revision against the local development database
uv run alembic revision --autogenerate -m "describe the change"

# Apply migrations
docker compose run --rm migrate alembic upgrade head

# Show current revision
docker compose run --rm migrate alembic current

# Show revision history
docker compose run --rm migrate alembic history --verbose

# Downgrade one revision on an approved disposable database only
docker compose run --rm migrate alembic downgrade -1

# Check model and schema drift
docker compose run --rm migrate alembic check

# Generate offline SQL for review
docker compose run --rm migrate alembic upgrade head --sql
```

`alembic/env.py` takes a PostgreSQL advisory lock to serialize concurrent online migration runs. PostgreSQL 12 and later allow `ALTER TYPE … ADD VALUE` inside a transaction, but the new enum value cannot be used until commit. Use an Alembic `autocommit_block` if the migration needs the value immediately.

```python
def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute("ALTER TYPE currency ADD VALUE IF NOT EXISTS 'GBP'")
```

PostgreSQL has no `DROP VALUE`. Retire the value or recreate the enum type and cast the affected columns with an approved migration. Restart services after recreating a type because asyncpg caches type codecs on connections.

## Verification

Run the standard [quality gates](docs/development/quality-gates.md) from the repository root. Integration tests require authorized disposable Docker resources.

```bash
uv run --locked python scripts/tasks.py check
uv run --locked python scripts/tasks.py check-all
uv run --locked pytest tests/test_api_payments.py -m integration
```

Tests cover authentication, validation, HTTP replay and concurrent key use, atomic outbox writes, broker outages, retry routing and DLQ, webhook retries and HMAC, and database enum type names. See the [test map](docs/development/testing.md) for scope.

## Project structure

- `app/` contains the API, services, persistence and messaging.
- `alembic/` contains migrations.
- `tests/` contains unit and integration tests.
- `scripts/` contains the task runner, validator and demo webhook receiver.
- [Project knowledge base](docs/index.md)
