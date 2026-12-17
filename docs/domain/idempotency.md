# Payment creation and idempotency

Authenticated `POST /api/v1/payments` requires a global `Idempotency-Key` of 1 to 255 characters. A missing or invalid key or invalid body returns 422 even when the key already exists. Authentication still applies to every attempt.

- A new key creates one payment and one outbox event atomically and returns 202 without a replay header.
- An equivalent request returns 202 with the original `payment_id`, original `created_at`, current `status` and `X-Idempotent-Replay: true`.
- A different valid request under that key returns 409 with `{"detail":"Idempotency key already used with a different request"}` and no replay header. The original payment and event remain unchanged. This also applies to terminal payments.

## What counts as equivalent

All five validated fields must match the stored payment. Amounts compare as Decimal values and currencies as enum values. Description whitespace is stripped. Missing and null descriptions match, while an empty string is distinct. Metadata defaults to an empty object and uses PostgreSQL JSONB equality. Object key order and numeric scale do not matter. Array order and JSON types do matter, so `true` differs from `1`. Webhook URLs compare as validated URL strings, including the query.

## Concurrent requests

The database unique constraint determines the winner. After IntegrityError the service rolls back before looking up the key. If the row exists, its values determine replay or conflict. Otherwise the original error propagates. Arrival order does not determine which request commits.

This contract covers HTTP creation only. See [ADR-0007](../decisions/ADR-0007-idempotency-conflict.md) for the breaking change and [payment lifecycle](../architecture/payment-lifecycle.md) for asynchronous processing and delivery risks.
