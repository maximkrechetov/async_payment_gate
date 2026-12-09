---
name: rabbitmq-messaging
description: Change or investigate FastStream handlers, RabbitMQ topology, event contracts, acknowledgement, retry TTL/DLX, DLQ or message delivery semantics.
---

# Rabbitmq Messaging

Follow applicable AGENTS.md instructions. For analysis-only requests, do not edit files.

## Workflow

1. Read `app/broker/AGENTS.md`, `app/broker/{core,topology,handlers,publisher}.py`, `app/consumer.py`, `app/schemas/events.py` and retry settings in `app/core/config.py` (expand the brace shorthand manually if needed).
2. Trace exchanges, bindings, routing keys, durability and message identifiers. Inspect startup topology declaration and all publishers before changing topology.
3. Trace normal return, retry publication and exhausted attempts. Verify how the installed FastStream version handles acknowledgement and exceptions; do not infer broker guarantees from a Python return alone.
4. Preserve event ID across retries, increment attempt, and distinguish retry message ID from outbox row ID. Keep retry TTL/DLX and terminal DLQ semantics compatible.
5. Consider failure publishing a retry, duplicates after publication before acknowledgement, malformed messages and concurrent deliveries. Existing handler catches broad Exception; do not silently change its classification policy.
6. Implement the approved change, considering existing queued messages and rolling compatibility. If gateway or payment state semantics are affected, flag the impact to the main agent, who coordinates the required payment-processing work.
7. Test handler policy in `tests/test_unit.py`; verify actual routing, TTL and DLQ with `tests/test_rabbit.py`. Mock-only tests cannot prove broker delivery behavior.

## Verification
`uv run pytest tests/test_unit.py tests/test_rabbit.py` (RabbitMQ integration requires Docker).
