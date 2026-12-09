# Messaging instructions

## Context

- `core.py`: shared RabbitBroker; `topology.py`: exchanges, queues, bindings.
- `handlers.py`: handle_payment_created and retry decisions.
- `publisher.py`: PaymentEventPublisher.schedule_retry.
- Also inspect `app/consumer.py`, `app/outbox_worker.py`,
  `app/repositories/outbox.py`, `app/schemas/events.py` and retry settings.

## Topology and contracts

- Preserve durable direct exchanges and queues in topology.py.
- payments / payments.new routes to payments.new.
- payments.retry / payments.retry routes to the retry queue, whose DLX
  returns expired messages to payments / payments.new.
- payments.dlx / payments.dead routes to payments.dlq.
- Preserve existing queue arguments and bindings; incompatible declarations
  may fail against existing queues. Do not purge or recreate shared queues.
- Preserve PaymentCreatedEvent fields and attempt numbering (starts at 1).
- Retry copies the event with attempt + 1 and preserves event_id.
- Outbox publication uses row.id as message_id; retry uses event.event_id.
  Do not assume these identifiers are interchangeable or deduplicate delivery.

## Delivery and retries

- Preserve persistent publication and await retry publication before return.
- The handler currently catches Exception, schedules retry below max_attempts,
  otherwise calls mark_technical_failure and re-raises. Do not describe this
  as selective transient-error handling or guaranteed failure persistence.
- Retry delay uses per-message expiration and DLX, not a blocking sleep.
- Verify actual ACK/reject/requeue behavior against the locked FastStream
  version and real broker; do not infer it solely from handler return/raise.
- Consider publish failure, redelivery and duplicate external effects.

## Outbox relay

- Preserve lock_pending() and its FOR UPDATE SKIP LOCKED behavior.
- publish_batch() holds a database transaction while publishing the batch;
  mark published only after publish returns successfully.
- Verify publisher confirmation/routing semantics when changing publication.
- A broker publish and DB commit are not atomic; duplicate delivery is possible.
- On publish failure retain pending state, increment attempts, record error
  and reschedule available_at using capped backoff. No explicit attempt limit.
- Do not confuse outbox retries with bounded payment or webhook retries.

## Verification

- tests/test_unit.py covers handler retry decisions with doubles.
- tests/test_rabbit.py covers real broker routing, rejection and outbox relay.
- Add real consumer integration coverage for changed ACK/redelivery semantics;
  direct handler calls and manual broker rejection are not sufficient proof.
