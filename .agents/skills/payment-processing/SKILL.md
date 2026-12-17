---
name: payment-processing
description: Implement or review payment creation, HTTP idempotency, gateway processing, payment state transitions, or webhook delivery in async_payment_gate.
---

# Payment Processing

Follow applicable AGENTS.md instructions. For analysis-only requests, do not edit files.

## Workflow

1. Read `app/services/AGENTS.md`, the relevant service, `app/db/models.py`, and affected API/event schemas. Use rabbitmq-messaging for broker changes and transactional-outbox for outbox changes.
2. Trace the existing request or event from entry point to durable state and external effects. Identify each commit and rollback boundary. Preserve atomic payment/outbox creation. Verify ADR-0007 equivalence after rollback, current status on 202 replay and 409 without a replay header or new writes on conflicting valid bodies.
3. Classify success, business decline and technical failure. Inspect `PaymentProcessor.handle`, `mark_technical_failure` and `PaymentGatewayEmulator` before changing behavior. Do not retry terminal business outcomes.
4. Identify concurrent deliveries and crashes before/after gateway calls and commits. The PENDING guard is not concurrency-safe; the gateway is an emulator. Do not claim exactly-once or silently introduce a real provider.
5. For webhook changes inspect `WebhookNotifier.send`: preserve exact transmitted bytes, HMAC-SHA256 and separate delivery state. Consider failure after payment commit, repeated delivery and SSRF. Existing code has no durable webhook recovery guarantee.
6. Implement the smallest approved change. Use deterministic emulator metadata and `httpx.MockTransport` where appropriate.
7. Extend `tests/test_payments_db.py` or `tests/test_api_payments.py` with relevant regression cases. Assert durable state and external call counts; use separate sessions for race tests. Run targeted tests and report unresolved failure windows.

## Verification
`uv run pytest tests/test_payments_db.py tests/test_api_payments.py` (Docker required). Select relevant cases with `-k` during iteration.
