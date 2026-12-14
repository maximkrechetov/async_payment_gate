# Payment lifecycle

1. Validate API key, request body and idempotency header.
2. Insert payment and outbox event, commit together, return HTTP 202. Replay returns existing payment.
3. Relay locks eligible rows, publishes and commits publication state.
4. The consumer locks the payment row and checks its current status and logical attempt.
5. Invoke the gateway emulator while holding the row lock and commit the attempt and outcome in the same transaction.
6. Send webhook, then commit independent delivery outcome.

The last `GatewayUnavailable` commits a failed payment under the row lock without a webhook. Infrastructure retries preserve the logical attempt. Business decline is terminal and triggers a webhook. A lost transaction can allow the emulator call to repeat. A crash between outcome commit and webhook delivery can strand notification.

The consumer refreshes the payment under the row lock, including after an ambiguous commit before deciding whether to retry. An eligible pending row can repeat its current logical attempt. A stale delivery skips the gateway. If a database connection is lost while the emulator is still running, a later delivery may obtain the lock and start another call.

Evidence: `app/services/payments.py`, `app/services/processing.py`, `app/broker/handlers.py`.
