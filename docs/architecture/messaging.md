# Messaging

All three exchanges are durable direct exchanges; queues are durable.

| Exchange | Routing key | Queue | Dead-letter destination |
|---|---|---|---|
| payments | payments.new | payments.new | payments.dlx / payments.dead |
| payments.retry | payments.retry | payments.retry | payments / payments.new |
| payments.dlx | payments.dead | payments.dlq | None declared |

`PaymentCreatedEvent` has event_id, payment_id, occurred_at and attempt (default 1). For a nonfinal `GatewayUnavailable`, the consumer schedules the next logical attempt with persistent publication and per-message expiration. Defaults are three logical attempts and delays of 2 and 4 seconds. Initial message ID is the outbox row ID. Retry message ID is the event ID. The last gateway failure is committed before the consumer rejects the message.

Infrastructure retries preserve the logical attempt. The AMQP header `payment-infra-retry-v1` is an integer from 0 to 3. Missing means 0, including for legacy deliveries. Booleans, other types, out-of-range values and unsupported versions are rejected. Each delayed infrastructure retry advances the header and uses the next minimum delay of 2, 4 or 8 seconds. A new gateway attempt resets the header. TTL forwarding may wait for an earlier message in the queue.

The retry publisher serializes mandatory publications on a dedicated confirmed channel. The consumer ACKs the original after a positive confirmation with return handling. If publication fails or is ambiguous, the consumer retries the intended publication within the remaining infrastructure budget and retains the original unacknowledged. After exhaustion it logs a diagnostic and rejects without requeue while the consumer channel is available. If that channel is lost, normal redelivery can restore the original counter. Lost confirmations can create duplicate copies and separate retry branches. Infrastructure exhaustion leaves the payment status intact. Later TTL forwarding and DLQ delivery retain the existing broker failure windows, including interruption after the last gateway failure is committed. See [ADR-0004](../decisions/ADR-0004-payment-concurrency.md).

Evidence: `app/broker/topology.py`, `handlers.py` and `publisher.py` in `app/broker/`, `app/schemas/events.py`. Tests: `tests/test_rabbit.py`, `tests/test_unit.py`.
