---
name: integration-testing
description: Design, implement or debug pytest integration or concurrency tests involving PostgreSQL, RabbitMQ, FastAPI, outbox, payments or webhook delivery.
---

# Integration Testing

Follow applicable AGENTS.md instructions. For analysis-only requests, do not edit files.

## Workflow

1. Read `tests/AGENTS.md`, `tests/conftest.py`, `pyproject.toml` and the nearest existing tests. Choose a test layer based on the guarantee being verified.
2. Reuse shared `pg_dsn`, `engine`, `session_factory`, `session`, `api`, `rabbit_url`, `rabbit` fixtures or the existing API-specific fixture family. Inspect scope and cleanup before adding fixtures. Use the `channel` fixture in `test_rabbit.py` where applicable.
3. For unit cases use mocks at external boundaries; for database atomicity, constraints and concurrency use PostgreSQL. For routing, TTL and DLQ use real RabbitMQ. Mark Docker-dependent tests `integration`.
4. Create deterministic inputs and use bounded waits for asynchronous work. For race tests coordinate independent sessions/tasks explicitly; do not rely on arbitrary sleep to create overlap. Assert durable outcomes and count side effects.
5. For webhooks use controllable HTTPX responses and verify exact signature bytes where relevant. Keep test secrets and resources isolated.
6. Run targeted tests first, then relevant suites. Do not start destructive cleanup against shared services or weaken assertions to pass. If Docker is unavailable, state which tests were not run.

## Verification

Run targeted tests first and the required suites from `docs/development/quality-gates.md`. Return commands, exit codes, test counts, skips and coverage gaps to the main agent for the task's verification report.
