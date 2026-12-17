# ADR-0007: Reject conflicting payment requests in v1

Status: Accepted
Date: 2026-12-17

## Context

[TD-004](../engineering/known-limitations.md) concerns reuse of an Idempotency-Key with a different valid body. The previous contract returned 202 even if a client changes the amount or webhook destination. The original payment remained unchanged. A client that accidentally reuses an order key can therefore mistake an earlier payment for acceptance of a new order.

## Decision

Change the existing `POST /api/v1/payments` in place. The service is a demo with test requests only. Keep the global unique key, including for previously stored payments.

| Authenticated v1 request | Response | Database effect |
|---|---|---|
| Invalid body or missing or invalid key | 422 before replay lookup | None |
| Valid request with unused key | 202 with payment ID, status and creation time | Commit one payment and one outbox event together |
| Existing key and equivalent body | 202 with original ID, current status, original creation time and `X-Idempotent-Replay: true` | None |
| Existing key and different body | 409 with `{"detail":"Idempotency key already used with a different request"}` | None |

Only equivalent replays receive the replay header. Preserve authentication and key validation. Use the existing IdempotencyConflictError handler with a constant message. Exclude payment details, differing fields and key values from conflict responses and diagnostics.

### Equivalence

Compare the validated PaymentCreate fields to the stored payment after rolling back the failed insert and loading the row by key. Re-raise the original IntegrityError if no row matches. Keep the unique constraint as the arbiter for simultaneous inserts. With different bodies, the committed row wins even if its request arrived later.

| Field | Comparison |
|---|---|
| amount | Exact validated Decimal value. `100.0` and `100.00` match. |
| currency | Same validated currency enum value. |
| description | Compare after schema whitespace stripping. Omitted and null match. Empty string differs from null. |
| metadata | PostgreSQL JSONB equality against the validated value serialized as for insertion. Object key order is irrelevant, array order matters, numeric equivalents match and booleans differ from numbers. Omitted defaults to `{}`. |
| webhook_url | Compare the validated URL string as stored. Preserve path and query distinctions, including query order. |

Exclude server-generated fields and processing state. Apply the same rules to historical rows without a backfill. This relies on the five stored fields remaining unchanged. Future validation or URL normalization changes must account for existing rows. No raw request body is stored.

## Alternatives considered

- Keep key-only replay. Clients could miss accidental key reuse.
- Add a v2 endpoint. This would preserve old behavior at the cost of maintaining two contracts without active clients.
- Store a request fingerprint. This would require canonicalization and a policy for historical rows. Hashing raw bytes would reject equivalent JSON.

## Consequences and risks

Update demo clients to handle 409 before retrying. Reconcile the original order before using a new key. Automatic retries with fresh keys can create duplicate payments. A global key also lets an authenticated caller test for a match. Reassess scope before introducing multiple tenants.

Replace all API instances together to avoid mixed responses. No schema migration, data reset or worker upgrade is needed. Rolling back the API restores key-only 202 behavior and hides conflicts again.

## Evidence and verification

The [route](../../app/api/payments.py) documents the responses. The [service](../../app/services/payments.py) compares validated fields and uses the [repository](../../app/repositories/payments.py) for JSONB equality. The [handler](../../app/main.py) returns the conflict detail.

[API tests](../../tests/test_api_payments.py) exercise normalization, field mismatches, unchanged terminal payments, authentication, validation, OpenAPI and concurrent inserts. [Database tests](../../tests/test_payments_db.py) verify rollback and propagation of unrelated integrity failures.

## Approval and supersession

On 2026-12-17 the maintainer approved the breaking v1 change for the demo, replacing the proposed v2 rollout. This supersedes the changed-body replay expectation in ADR-0004 AC-4 and earlier stabilization records. Payment processing and delivery decisions are unchanged.
