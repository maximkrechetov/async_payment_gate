# Payment lifecycle

1. Validate API key, request body and idempotency header.
2. Insert payment and outbox event, commit together, return HTTP 202. On key reuse, [equivalent requests](../domain/idempotency.md) return the existing payment with 202 and conflicting requests return 409. Neither creates another event.
3. Relay locks eligible rows, publishes and commits publication state.
4. The consumer locks the payment row and checks its current status and logical attempt.
5. Invoke the gateway emulator while holding the row lock and commit the attempt and outcome in the same transaction.
6. Store one eligible webhook job with the terminal payment commit. The separate webhook worker reserves an attempt, sends HTTP outside the database transaction and persists the delivery outcome.

The last `GatewayUnavailable` commits a failed payment under the row lock without a webhook. Infrastructure retries preserve the logical attempt. Business decline is terminal and creates a webhook job. A lost payment transaction can allow the emulator call to repeat. After a successful commit, the webhook worker can recover the job independently.

The consumer refreshes the payment under the row lock, including after an ambiguous commit before deciding whether to retry. An eligible pending row can repeat its current logical attempt. A stale delivery skips the gateway. If a database connection is lost while the emulator is still running, a later delivery may obtain the lock and start another call.

Evidence: `app/services/payments.py`, `app/services/processing.py`, `app/broker/handlers.py`.
