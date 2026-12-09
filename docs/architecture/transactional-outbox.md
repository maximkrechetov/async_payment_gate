# Transactional outbox

`PaymentService.create` flushes the payment, adds a `payment.created` outbox row with JSON event payload, then commits. No broker connection is required by the API.

`OutboxRepository.lock_pending` filters pending rows with `available_at <= now()`, orders by creation, limits the batch and uses `FOR UPDATE SKIP LOCKED`. `publish_batch` holds the transaction across publication; persistent messages use the row ID as message ID. Successful publish calls mark rows published; exceptions increment attempts, truncate last error to 2000 characters and defer availability using capped exponential delay. No explicit attempt limit exists. A batch commit failure after publication permits duplicate delivery. Persistence flags alone do not prove broker confirmation or routing guarantees.

Evidence: `app/services/payments.py`, `app/repositories/outbox.py`, `app/outbox_worker.py`. Relevant tests: `test_outbox_rollback_leaves_no_payment`, `test_outbox_relay_publishes_and_marks`, `test_relay_keeps_event_when_broker_down`.
