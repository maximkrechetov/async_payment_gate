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
