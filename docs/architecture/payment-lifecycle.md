# Payment lifecycle

1. Validate API key, request body and idempotency header.
2. Insert payment and outbox event, commit together, return HTTP 202. Replay returns existing payment.
3. Relay locks eligible rows, publishes and commits publication state.
4. Consumer loads payment; missing or non-pending payments are skipped.
5. Commit attempt number, invoke gateway emulator, commit terminal outcome and processed time.
6. Send webhook, then commit independent delivery outcome.

Technical exceptions are handled by the subscriber retry policy. On exhaustion it attempts to mark a pending payment failed and re-raises; this path does not send a webhook. A business decline is terminal and does send a webhook. Concurrent consumers can both pass the pending check; a crash between outcome commit and webhook delivery can strand notification.

Evidence: `app/services/payments.py`, `app/services/processing.py`, `app/broker/handlers.py`.
