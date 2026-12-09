# Messaging

All three exchanges are durable direct exchanges; queues are durable.

| Exchange | Routing key | Queue | Dead-letter destination |
|---|---|---|---|
| payments | payments.new | payments.new | payments.dlx / payments.dead |
| payments.retry | payments.retry | payments.retry | payments / payments.new |
| payments.dlx | payments.dead | payments.dlq | None declared |

`PaymentCreatedEvent` has event_id, payment_id, occurred_at and attempt (default 1). Retry copies the event with incremented attempt, persistent publication and per-message expiration. Initial message ID is outbox row ID; retry message ID is event ID. Defaults: three processing attempts total, delays 2 and 4 seconds. Handler catches Exception, schedules retry below limit, otherwise attempts technical failure marking and re-raises. Actual ACK/reject behavior depends on FastStream and runtime; do not infer it from topology alone.

Evidence: `app/broker/topology.py`, `handlers.py` and `publisher.py` in `app/broker/`, `app/schemas/events.py`. Tests: `tests/test_rabbit.py`, `tests/test_unit.py`.
