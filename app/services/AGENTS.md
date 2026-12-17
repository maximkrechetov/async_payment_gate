# Service instructions

## Context

- `payments.py`: PaymentService and atomic payment/outbox creation.
- `processing.py`: PaymentProcessor, payment outcomes and webhook state.
- `gateway.py`: PaymentGatewayEmulator; no real payment provider.
- `webhook.py`: WebhookNotifier, signing and HTTP delivery.
- Inspect `app/db/models.py`, `app/schemas/` and relevant repositories.
- For changes affecting retry or event contracts, read `app/broker/AGENTS.md`.

## Payment creation

- Preserve the flush of Payment before building PaymentCreatedEvent.
- Commit payment and outbox together; do not publish from PaymentService.
- Preserve rollback before looking up an existing idempotency key after
  IntegrityError. Re-raise when no matching payment exists.
- Preserve CreateResult.replayed and current status for equivalent requests.
- Follow ADR-0007 for all five fields, including JSONB equality. Raise
  IdempotencyConflictError for a different valid request under the same key.

## Processing and external effects

- Preserve the distinction between gateway decline and GatewayUnavailable.
- Current handle() commits the attempt, then the payment outcome, then
  webhook delivery state. Do not reorder or merge these boundaries casually.
- Keep payment outcome durable before sending a webhook; a failed delivery
  must not undo the payment outcome.
- Missing or non-PENDING payments currently return without charging.
- A PENDING check is not an atomic claim: concurrent deliveries can charge
  twice. Do not claim concurrency-safe processing without evidence.
- A crash after outcome commit can leave a webhook pending; redelivery of a
  terminal payment does not resume it. Do not claim guaranteed delivery.
- mark_technical_failure() only changes PENDING payments and currently logs
  and rolls back on errors; do not assume its return proves persistence.
- Preserve the emulator's metadata.force modes: succeed, decline, crash.

## Webhooks

- Preserve PaymentWebhookPayload and the exact serialized bytes used for
  HMAC-SHA256, X-Signature (sha256=...) and X-Payment-Id.
- Keep HTTP retry settings separate from payment and outbox retries.
- Preserve async HTTP client lifecycle and bounded attempts.
- URL syntax validation is not SSRF protection; flag destination risks.

## Verification

- Use tests/test_payments_db.py and tests/test_api_payments.py for persistence
  and replay behavior; tests/test_unit.py for relevant validation.
- Use deterministic emulator modes and httpx.MockTransport for webhooks.
- For concurrency changes use separate sessions and assert gateway call count;
  sequential replay tests do not establish concurrent safety.
- For delivery changes test failure, retry, signature bytes and crash windows.
