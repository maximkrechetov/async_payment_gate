# ADR-0005: Persist webhook delivery intent in PostgreSQL

Status: Accepted
Date: 2026-12-15

The maintainer approved M2 and authorized M3, including the dedicated Compose service, 365-day scheduled backoff ceiling, database deadlines and healthy worker profile.

## Context

On baseline `2452b2e7726348181f54b440f5cdbca50aef80b2`, the consumer commits the terminal payment before sending an inline webhook. A process failure or uncertain commit can strand the webhook. A valid terminal payment redelivery skips both the gateway and the webhook. The existing payment outbox publishes payment creation events. Its contract and topology remain unchanged.

## Decision

Write one durable delivery job atomically with a new gateway success or business decline. Leave technical gateway exhaustion notification-free. Infrastructure retry exhaustion creates no terminal payment or delivery job. Terminal event redelivery remains a no-op. Legacy payment rows are never automatically selected or backfilled. A dedicated PostgreSQL worker owns delivery, with short transactions and one HTTP attempt per durable reservation.

### Proposed schema

Add `webhook_deliveries` in a new revision after `0001_initial`. Application column names and database constraint names below are the proposed M3 contract.

| Column | PostgreSQL type | Nullability and default |
|---|---|---|
| `payment_id` | `uuid` | Primary key, foreign key to `payments.id`, ON DELETE RESTRICT |
| `state` | `text` | NOT NULL, default `pending` |
| `reserved_attempts` | `integer` | NOT NULL, default 0 |
| `max_attempts` | `integer` | NOT NULL, copied from settings at intent creation |
| `base_delay_seconds` | `double precision` | NOT NULL, copied from settings at intent creation |
| `available_at` | `timestamptz` | Nullable, default `clock_timestamp()`. Due time for PENDING, lease expiry for IN_FLIGHT, NULL for terminal state |
| `owner_token` | `uuid` | Nullable, fresh UUID on each reservation |
| `last_outcome` | `text` | Nullable, latest durably observed result or expired reservation: `success`, `unsuccessful`, `unknown` |
| `finished_at` | `timestamptz` | Nullable, DB time at terminal outcome |
| `created_at` | `timestamptz` | NOT NULL, default `clock_timestamp()` |

Use the primary key `pk_webhook_deliveries` for exactly one intent per payment and `fk_webhook_deliveries_payment_id` for the FK. Payload and destination come from the committed payment. Preserve the existing immutable payload inputs and reload a snapshot before HTTP. Keep the existing public payment webhook fields as the projection. No new publicly exposed values or wire fields.

- `ck_webhook_deliveries_budget`: `max_attempts >= 1 AND reserved_attempts BETWEEN 0 AND max_attempts`.
- `ck_webhook_deliveries_delay`: `base_delay_seconds >= 0 AND base_delay_seconds < 'Infinity'::double precision`, excluding NaN and infinities.
- `ck_webhook_deliveries_outcome`: `last_outcome IS NULL OR last_outcome IN ('success','unsuccessful','unknown')`.
- `ck_webhook_deliveries_shape`: an explicit OR across these valid rows. In SQL use null-safe checks for required outcome values so CHECK cannot pass on UNKNOWN.

| State | `available_at` | Owner | Finished | Attempts and outcome |
|---|---|---|---|---|
| `pending` | Set | NULL | NULL | attempts < max. At zero outcome is NULL. Above zero outcome is unsuccessful or unknown |
| `in_flight` | Set | Set | NULL | attempts ≥ 1. Outcome may be NULL for the first reservation, otherwise unsuccessful or unknown |
| `delivered` | NULL | NULL | Set | attempts ≥ 1 and outcome success |
| `failed` | NULL | NULL | Set | attempts = max and outcome unsuccessful or unknown |

Create one partial B-tree `ix_webhook_deliveries_available` on `(available_at, payment_id)` for `state IN ('pending','in_flight')`. Express the fixed state predicate in the poll query so it can use the partial index. Order by due time and payment ID. Select only due rows using PostgreSQL time, with `FOR UPDATE SKIP LOCKED` and limit one per free worker slot. No extra index duplicates the primary key. Use SQL constraints and tests to validate persisted state shapes.

### Transactions and ownership

1. **Finalize and enqueue.** Under the ADR-0004 payment row lock, store the terminal result and insert the new job in the same commit. A rollback leaves neither write. A lost commit response follows the existing fresh payment-state reconciliation. If terminal state was committed, the job committed with it. Keep the TD-001 logical attempt, stale event, ACK and DLQ rules. Remove inline webhook sending from this path only when the worker is deployed under the approved rollout.
2. **Claim or recover.** A free slot selects a due job in a short transaction. For PENDING, set IN_FLIGHT, issue a fresh token, increase reservations by one, set expiry from PostgreSQL `clock_timestamp() + lease`, and update `payments.webhook_attempts` in the same commit. An expired IN_FLIGHT job is first reconciled as unknown. If budget remains, transition to PENDING with due time at the prior lease expiry plus the applicable retry delay. If budget is exhausted, atomically finalize FAILED and update the public projection. Recovery alone spends no reservation and sends no HTTP.
3. **Send.** Obtain a detached payload snapshot and release DB resources. A reservation authorizes one application-level POST. Recheck token and sufficient remaining time using PostgreSQL time immediately before dispatch in a short read transaction, then close it. Reconcile an ambiguous claim commit in a new transaction before any POST. If ownership, available time or DB state cannot be verified, skip dispatch and let lease expiry recover the reservation. A process pause after this check can still overlap another sender. Never re-send under the same reservation after an HTTP attempt or ambiguous send.
4. **Finish.** In a new short transaction, change the job only if it is IN_FLIGHT, the token matches and its lease is still live at the guarded update. Check against PostgreSQL time after acquiring the job lock. If the guard fails, write nothing to the payment projection. A success commits DELIVERED, `webhook_delivered_at` and a cleared error together with the job. A retryable outcome with budget remaining clears ownership, persists the outcome and a due time, and leaves public status PENDING. Exhaustion commits FAILED, a safe diagnostic and a null delivered timestamp with the job. Charge the backoff from result handling DB time, or from the previous lease expiry when recovering expiry. An ambiguous completion rereads from a fresh transaction. It can reapply only the locally known result under the same live token if still necessary. It does not send HTTP again.

All worker writes acquire job then payment. The payment producer locks payment and only inserts a genuinely new, invisible job. Terminal payment redelivery never locks an existing job. Keep network and sleep outside transactions. Use READ COMMITTED and independent AsyncSession instances. Set bounded worker DB pool acquisition and short transaction deadlines. After expiry, the old token is unusable even if a different worker has not claimed the row yet.

### Attempt and public outcome contract

Defaults remain `WEBHOOK_MAX_ATTEMPTS=3`, `WEBHOOK_BASE_DELAY=1` and `WEBHOOK_TIMEOUT=5`. The first attempt is immediately eligible. The minimum delays after reservations 1 and 2 are 1 and 2 seconds at defaults. Keep existing exponential backoff and existing 2xx/HTTPError policy. Persist max attempts and base delay for each job so restart and config drift cannot reset or reinterpret its budget. The worker performs one POST per reservation without notifier, redirect or transport retry multiplication.

`webhook_attempts` represents durable reservations on new jobs. A reservation consumes budget even when no POST occurs. Older rows retain their historical values. Record a known unsuccessful response separately from unknown delivery. Treat transport failure conservatively as unknown when receipt cannot be disproved, including timeout, interrupted request and expired ownership. No new public status. FAILED means no confirmed success was durably recorded within the budget. Prior ambiguous attempts may have reached the receiver even if the last response was a known error.

Serialize the same `PaymentWebhookPayload` from the terminal payment and preserve stored destination, JSON fields, Decimal encoding, UTF-8 compact serialization, `Content-Type`, `X-Payment-Id` and `X-Signature`. Sign the exact transmitted bytes. Do not copy secrets into job rows. Use the existing configured signer and align worker secret configuration with the outgoing consumer.

### Worker configuration and operation

| Setting | Default | Proposed validation |
|---|---:|---|
| `WEBHOOK_WORKER_POLL_INTERVAL` | 1 s | Positive and finite |
| `WEBHOOK_WORKER_CONCURRENCY` | 5 | Integer from 1 through `POSTGRES_POOL_SIZE` |
| `WEBHOOK_WORKER_ATTEMPT_DEADLINE` | 10 s | Positive, at least `WEBHOOK_TIMEOUT`, at most 365 days for safe interval arithmetic |
| `WEBHOOK_WORKER_LEASE_DURATION` | 30 s | Greater than attempt deadline plus 5 s, at most 365 days for safe interval arithmetic. No heartbeat |
| Worker pool-slot wait (internal) | 5 s | Fixed initially, with no environment setting |
| Worker database operation bounds (internal) | 2 s lock, 3 s statement, 5 s total | Apply transaction-local PostgreSQL bounds. The overall deadline covers SQL and commit after checkout. Pool-slot acquisition has its own separate limit. Cancellation triggers cleanup and an interrupted commit is reconciled from fresh state. |
| `WEBHOOK_TIMEOUT` | 5 s | Positive and finite HTTPX operation timeout, alongside the 10 s overall asyncio deadline |
| `WEBHOOK_MAX_ATTEMPTS` | 3 | Positive integer fitting the database type |
| `WEBHOOK_BASE_DELAY` | 1 s | Finite and nonnegative. Reject combinations with an unrepresentable exponential delay or a proposed maximum scheduled interval above 365 days. Zero delay remains valid |

The 365-day ceiling is 31,536,000 seconds and does not change default retry delays. Validate the enqueue-captured retry policy on the producer and validate worker-specific settings only at worker startup. Calculate retry delays with bounded arithmetic, short-circuit zero delay, reject overflows before polling or enqueuing, and test extreme overrides. Keep the shared outbox retry helper unchanged. Use a worker-only pool sized to concurrency with zero overflow. Budget additional DB connections per worker process separately from the consumer pool. The 5 s completion margin is a dispatch guardrail and supplies no transaction completion guarantee. Use a final ownership check requiring at least the overall deadline plus that margin. Reserve no batch above available capacity. Keep one supervised task per slot, with rate-limited sleep after database errors or empty scans and no transaction during that sleep. Expected HTTP errors retain the current policy. An unexpected worker fault must surface to supervision rather than silently dropping a slot or the job.

Start a dedicated process via `python -m app.webhook_worker` after schema availability, validate settings and give it an owned HTTP client and engine. Stop claim intake on shutdown, await active attempts for up to the configured overall deadline plus 5 s, then cancel remaining tasks and close resources. Cancellation during claim or completion rolls back or leaves a commit to reconcile. Cancellation during HTTP leaves the reservation for lease recovery. Propagate cancellation. Do not reset a lease just because a worker exits. The database clock is authoritative for due and lease state. Sustained process, database or receiver outage can delay recovery.

Record state transitions using payment ID, attempt number, coarse outcome and latency. Track ready backlog, age of oldest due job, expired leases, terminal outcomes and database errors through available logs or counts. Use allowlisted error categories and optional HTTP status on the new path. Omit URLs, payloads, response bodies, signatures, secrets and raw exceptions from diagnostics. This adds visibility for TD-002 only.

### Migration and transition

Upgrade creates the table, constraints and index without changing existing rows or enums. Preserve Alembic's advisory lock and use a new revision. Validate clean install, upgrade from `0001_initial` with representative legacy payment rows, downgrade to `0001_initial` and re-upgrade in disposable PostgreSQL. Downgrade drops every job and its history, while payment projections remain. Application rollback leaves the additive schema in place. Production schema downgrade requires separate authorization.

Rollout: stop and drain the outgoing inline consumer, apply the additive migration, start the intent-writing consumer, then start the dedicated worker. Verify schema and worker readiness before declaring delivery operational. No overlapping versions. Rollback: stop payment intake and drain producers, then stop worker intake and drain or allow fenced leases to expire. Keep job state, public projections and unresolved outcomes. Resume the inline consumer only after the new producer and worker have stopped. It handles fresh payments. Existing durable jobs remain paused for reconciliation or later resumption. Never run both delivery mechanisms during the transition. No automated backfill or redrive.

## Alternatives considered

Terminal payment redelivery alone cannot cover a broker ACK or an absent redelivery. Scanning existing payment rows conflates legacy delivery history and technical failures, and moves scheduling contention onto the payment table unless new state is added. Broker-backed outbox delivery can make dispatch recoverable but adds a relay, delivery topology and message acknowledgement boundaries. A PostgreSQL job gives independent recovery with the narrowest approved cross-component change.

## Consequences and risks

| Window | Recovery |
|---|---|
| Crash before terminal commit | Roll back payment and intent together. TD-001 controls payment retry. |
| Crash after terminal commit or uncertain terminal commit | Committed job remains due. A rolled-back commit produces neither terminal payment nor job. Reconcile through TD-001. |
| Crash after claim, including before POST | Claim and reservation are one transaction. Recover after DB-clock expiry and retain the reserved number. |
| Crash during POST, accepted POST with lost response, or HTTP deadline | Treat delivery as unknown and retry only if budget remains. A duplicate request is possible. |
| HTTP success followed by DB failure | If the local result can still be persisted under the same live token, finish once. Otherwise expiry recovers bounded work. |
| Uncertain outcome commit | Fresh read distinguishes committed result or schedule from live incomplete ownership. Never use uncertainty as permission to resend under the same token. |
| Lease expires while sender is still running | Another worker may take over after recovery and retry delay. A stale or expired token cannot mutate the job or public projection. |
| Final attempt expires with unknown result | Reaper commits FAILED with unknown outcome and clears eligibility, without another reservation or POST. |
| Concurrent recovery | SKIP LOCKED serializes recovery for the same row. The terminal or rescheduled state is visible after commit. |

The protocol gives durable intent and bounded reservations under the persisted budget. Receiver effects may repeat after a process pause, lease expiry, an uncertain response or local persistence failure. A reservation can be lost before POST. Exactly-once delivery is outside the guarantee. The worker depends on a functioning database and adequate capacity. Historical recovery and the other technical debt items remain separate.

## Evidence and verification

See the [completed TD-002 plan](../plans/completed/2026-12-15-td-002-webhook-delivery-reliability.md) for AC-1–AC-4 and the baseline RED and GREEN results. Local acceptance used disposable PostgreSQL, separate sessions, synchronization barriers, a controllable receiver and explicit DB-clock eligibility. It verified reservation accounting, final-attempt expiry cleanup, stale-owner fencing, durable projection, both outcomes of uncertain claim and completion commits, wire bytes and TD-001 compatibility. The extra CLI smoke verified independent progress during a blocked request and recovery after graceful drain and restart.

The TD-001 load harness should continue to measure consumer admission, gateway overlap, ACK, latency and consumer connection reserve. Await webhook worker completion separately from payment ACK and retain the original webhook count and persisted outcome assertions. PostgreSQL fixture cleanup must remove delivery rows along with payments and outbox using verified disposable fixture cleanup.

Approved healthy worker profile: two dedicated worker processes, five slots each, ten due jobs and controlled HTTP responses taking at most one second. From the monotonic release of the poll barrier with both processes ready and all jobs committed and due, require all ten to reach confirmed public DELIVERED within 5 seconds on the isolated fixture, one POST per payment and zero repeated healthy claims, pool waits exhausted or idle transactions during HTTP. Run a second profile with an expired final reservation and due independent jobs. Require the expired job to reach FAILED without a POST and independent jobs to progress during recovery. Check due work by the next controlled poll, use a 5-second harness deadline once due and worker/DB are available, and separately verify the actual runtime polling setting. These targets apply to isolated fixture runs.

Proposed M3 manifest: `app/db/models.py`, one new `alembic/versions/0002_webhook_deliveries.py`, `app/repositories/webhook_deliveries.py`, `app/services/processing.py`, `app/services/webhook.py`, `app/core/config.py`, `app/webhook_worker.py`, and consumer lifecycle/constructor call sites in `app/consumer.py` and `app/broker/handlers.py` as needed. Add the worker service to `docker-compose.yml` and settings guidance as approved runner integration. Expected tests are `tests/test_webhook_delivery_db.py` and focused updates in `tests/conftest.py`, `tests/test_config.py`, `tests/test_payments_db.py`, `tests/test_rabbit.py` and `tests/test_payment_concurrency_load.py` for fixture, constructor, and TD-001 invariants. Update README and affected architecture and operations docs only in the subsequent implementation/verification stages.

## Approval and supersession

The maintainer approved the architecture, eligibility, durable attempt semantics, projection and preliminary worker defaults in M2. ADR-0003's separation of payment outcome from webhook outcome remains in effect, with its inline delivery mechanism replaced when implemented. ADR-0004 remains in effect. The maintainer approved the detailed manifest, validation bounds and load targets for M3. No migration or product code was changed in M2.
