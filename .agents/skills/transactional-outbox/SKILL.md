---
name: transactional-outbox
description: Implement, debug or review atomic payment/outbox writes, outbox polling, publication retries, concurrent relays or recovery after broker failure.
---

# Transactional Outbox

Follow applicable AGENTS.md instructions. For analysis-only requests, do not edit files.

## Workflow

1. Read `app/services/AGENTS.md`, `app/broker/AGENTS.md`, `app/services/payments.py`, `app/repositories/outbox.py`, `app/outbox_worker.py`, and the Outbox model.
2. Trace creation through flush, event serialization and commit; verify rollback removes both writes on failure. Keep the API independent of RabbitMQ.
3. Inspect `lock_pending` filters, ordering, batch size and FOR UPDATE SKIP LOCKED. Preserve transaction ownership; concurrent pollers must use independent sessions.
4. Trace `publish_batch` publication, status update and transaction commit. Confirm actual broker publication semantics from configuration and installed dependency where relevant; do not infer publisher confirms from `persist=True`.
5. Build a failure matrix: broker unavailable, malformed payload, publish succeeds but commit fails, simultaneous relays, delayed retry. Preserve `available_at`, capped backoff delay and absence of an explicit attempt limit unless a change is approved. Distinguish outbox row ID from event ID.
6. Implement scoped changes; do not introduce direct API publication or claim atomicity across PostgreSQL and RabbitMQ.
7. Extend `tests/test_rabbit.py` and `tests/test_payments_db.py` to check row state, actual published messages, rollback and retry timing as applicable. Report duplicate-publication risks.

## Verification
`uv run pytest tests/test_rabbit.py tests/test_payments_db.py` (Docker required).
