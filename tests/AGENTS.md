# Test instructions

## Test map

- test_unit.py: validation, auth prerequisites, backoff, handler retry policy.
- test_config.py: settings and environment prefixes.
- test_api_payments.py: HTTP contracts and concurrent idempotency.
- test_payments_db.py: persistence, processing, webhooks and enum type parity.
- test_rabbit.py: broker routing, rejection and outbox publication.

## Fixtures and isolation

- Use pytest/pytest-asyncio; asyncio_mode=auto and function-scoped async loops.
- Mark tests requiring Docker/PostgreSQL/RabbitMQ with integration.
- conftest.py provides pg_dsn, engine, session_factory, session, api,
  rabbit_url and rabbit. API contract tests have their own api_* fixtures.
- Reuse the relevant fixture family rather than starting duplicate containers.
- PostgreSQL fixtures use postgres:18-alpine and apply Alembic migrations;
  RabbitMQ uses rabbitmq:4-management-alpine.
- Preserve ASGITransport and get_session dependency overrides for HTTP tests.
- session_factory patches both app.db.session and app.outbox_worker factories.
- Fixtures truncate payments/outbox and purge queues: use only disposable
  test resources. Do not redirect them to shared or production services.
- Account for clean_env, imported settings and cached gateway/notifier instances
  when testing configuration. Restore overrides and close resources.

## Test design

- Use metadata.force=succeed/decline/crash and zero gateway delay for deterministic
  outcomes; use httpx.MockTransport and zero webhook backoff for HTTP tests.
- Assert persisted state, response contracts, outbox rows and actual side effects.
- For concurrent tests use separate sessions and controlled synchronization;
  avoid relying on arbitrary sleeps. Bound asynchronous waits with timeouts.
- Sequential test_consumer_is_idempotent does not prove concurrent charge safety.
- Direct handler tests and manual broker rejection do not prove FastStream ACK
  semantics; use a real consumer when testing those guarantees.
- Verify HMAC against actual request.content, not a reserialized payload.
- Add regression tests for changed failure paths; do not weaken existing assertions.

## Commands (repository root)

- Standard suites: use `test-unit`, `test-integration` or `test-all` through the task runner documented in `docs/development/quality-gates.md`.
- `uv run pytest tests/test_payments_db.py` (Docker required)
- `uv run pytest tests/test_rabbit.py` (Docker required)

Report actual results and distinguish skipped/unavailable Docker checks from passes.
