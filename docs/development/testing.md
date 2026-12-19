# Testing

Use `test-unit`, `test-integration` or `test-all` through the task runner described in [quality gates](quality-gates.md). Targeted pytest invocations remain valid. Integration tests require Docker and disposable PostgreSQL/RabbitMQ. Reuse fixtures in `tests/conftest.py`; never target shared databases. Use independent sessions for concurrent operations.

| File | Scope |
|---|---|
| test_unit.py | Validation, backoff, handler policy |
| test_config.py | Settings prefixes and overrides |
| test_api_payments.py | HTTP contract, 202 replay, 409 conflict, concurrent equal and conflicting requests, OpenAPI, health |
| test_payments_db.py | Atomic writes, processing, webhook, enum checks |
| test_rabbit.py | Retry routing, DLQ, relay and broker failure |
| test_task_runner.py | Task orchestration and preflight behavior |
| test_validate_ai.py | Structural metadata validation |

Existing tests are evidence of intended coverage, not proof of a passing run. Sequential consumer test does not prove concurrent exclusion. See `integration-testing` and `code-change-verification` skills.

## Outbox failure and recovery

Run locked pytest on tests/test_config.py and tests/test_unit.py for settings and local identity checks. After isolated Docker preflight use tests/test_outbox_db.py for PostgreSQL exhaustion, rollback, competing locks, CLI receipts and safe inventory. tests/test_rabbit.py observes real duplicate deliveries after injected faults. tests/test_outbox_migration.py exercises head and populated 0003 upgrades, transactional failure and 0004 downgrade refusal. tests/test_webhook_delivery_db.py pins its historical reversible path to 0003. Never redirect truncation or queue cleanup to shared resources.
