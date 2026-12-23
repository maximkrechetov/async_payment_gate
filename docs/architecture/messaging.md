# Messaging

All three exchanges are durable direct exchanges; queues are durable.

### Outbox publication

The relay owns a FastStream RabbitBroker per worker, separate from the consumer and the TD-001 retry publisher. Standalone batches get independent owners. A single task uses each owner sequentially. Every send carries the persisted route and row UUID as message ID. The locked client associates the invocation with a channel-local future. An ACK alone has no message ID. Reusing an ID is safe only while the prior disposition is settled or the previous owner has been retired.

On a mandatory return the client resolves that future first and reserves the old delivery tag for the trailing confirmation. The relay checks the actual returned frame, code 312, ID, exchange and key. That result wins even if a publisher ACK follows. A NACK can accompany partial delivery. On ambiguous outcomes or observed reconnect the relay discards the whole broker before admitting another send. Reconnection cannot supply missing confirmation evidence. An unverified close stops the relay. See [ADR-0010](../decisions/ADR-0010-confirmed-outbox-publication-outcomes.md).

Under the verified client mapping and RabbitMQ ordering, a positive correlated ACK with mandatory return handling supports routing to at least one queue. In the declared topology only payments.new matches the initial key. Additional bindings and alternate exchanges can route elsewhere. No confirmation proves consumer acknowledgement, business completion or exactly-once delivery. A client that silently loses an unmatched return can violate the correlation assumption. Requalify the client when upgrading.

### Declared routes

| Exchange | Routing key | Queue | Dead-letter destination |
|---|---|---|---|
| payments | payments.new | payments.new | payments.dlx / payments.dead |
| payments.retry | payments.retry | payments.retry | payments / payments.new |
| payments.dlx | payments.dead | payments.dlq | None declared |

`PaymentCreatedEvent` has event_id, payment_id, occurred_at and attempt (default 1). For a nonfinal `GatewayUnavailable`, the consumer schedules the next logical attempt with persistent publication and per-message expiration. Defaults are three logical attempts and delays of 2 and 4 seconds. Initial message ID is the outbox row ID. Retry message ID is the event ID. The last gateway failure is committed before the consumer rejects the message.

Infrastructure retries preserve the logical attempt. The AMQP header `payment-infra-retry-v1` is an integer from 0 to 3. Missing means 0, including for legacy deliveries. Booleans, other types, out-of-range values and unsupported versions are rejected. Each delayed infrastructure retry advances the header and uses the next minimum delay of 2, 4 or 8 seconds. A new gateway attempt resets the header. TTL forwarding may wait for an earlier message in the queue.

The retry publisher serializes mandatory publications on a dedicated confirmed channel. The consumer ACKs the original after a positive confirmation with return handling. If publication fails or is ambiguous, the consumer retries the intended publication within the remaining infrastructure budget and retains the original unacknowledged. After exhaustion it logs a diagnostic and rejects without requeue while the consumer channel is available. If that channel is lost, normal redelivery can restore the original counter. Lost confirmations can create duplicate copies and separate retry branches. Infrastructure exhaustion leaves the payment status intact. Later TTL forwarding and DLQ delivery retain the existing broker failure windows, including interruption after the last gateway failure is committed. See [ADR-0004](../decisions/ADR-0004-payment-concurrency.md).

Only a nonfinal gateway failure committed by the processor permits logical advancement. A similarly named exception from persistence has no such authority. Unresolved ordinary processing errors, including SQLAlchemy ArgumentError, use the same bounded infrastructure slots. Unknown errors may persist or follow an external effect. Repeating an eligible attempt can repeat an emulator call.

After an ordinary commit exception the processor rolls back and refreshes the payment under a new row lock. Missing, terminal or newer state ends processing. Eligible pending state or failed reconciliation uses same-number recovery after cleanup. A failed read cannot establish whether a commit succeeded. Cancellation propagates separately. See [ADR-0008](../decisions/ADR-0008-consumer-failure-classification.md).

If rollback and session invalidation both fail, the consumer emits a critical `cleanup_failed` diagnostic. It leaves the source unacknowledged without publishing a retry, even at infrastructure exhaustion. The delivery occupies one of five prefetch slots until channel or connection closure. Five such failures can stall this subscriber indefinitely. Investigate database health and remaining transactions before a controlled consumer restart. Closure can redeliver other unsettled work too. No automatic channel restart or recovery deadline is provided.

Evidence: `app/broker/topology.py`, `handlers.py` and `publisher.py` in `app/broker/`, `app/schemas/events.py`. Tests: `tests/test_rabbit.py`, `tests/test_unit.py`.
