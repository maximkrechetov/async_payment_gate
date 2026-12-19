# ADR-0009: Bound committed outbox failures and quarantine events for operator recovery

Status: Accepted
Date: 2026-12-18

## Context

[TD-006](../engineering/known-limitations.md) concerns automatic relay work. At master 26cf71ac5b899f1424848a159261c695342c97fc the due query has no budget predicate. Every handled exception in app/outbox_worker.py schedules another cycle. The 60-second default caps one delay. M1 observed twelve failures with unchanged identity and a separate arithmetic failure at 1025. A poison event can keep consuming database work, and broker outages can affect many pending payments.

See the [persistent plan](../plans/completed/2026-12-18-td-006-unbounded-outbox-retries.md) for reproduction, failure inventory, acceptance tests and the implementation manifest. ADR-0001 through ADR-0003 are historical observations. Preserve accepted ADR-0004 through ADR-0008, including consumer and webhook recovery, destination policy, payment replay and origin-aware disposition.

## Decision

### Direction approved for design

The maintainer selected maximum committed failures, durable QUARANTINED, single-event audited operator redrive, minimal diagnostics, and unchanged batch transactions and FOR UPDATE SKIP LOCKED. No durable send reservation, ownership lease, second publisher, public endpoint, new queue or cross-component retry policy.

### Settings and arithmetic

Extend app/core/config.py OutboxSettings using the existing OUTBOX_ prefix, environment over dotenv over defaults for ordinary startup. Settings are loaded once per process. Missing individual fields use defaults. An explicitly empty value is invalid. No automatic reload.

| Field | Environment | Type | Default | Inclusive domain |
|---|---|---|---|---|
| max_failures | OUTBOX_MAX_FAILURES | int | 20 | 1 to 100 |
| base_delay | OUTBOX_BASE_DELAY | float seconds | 1 | 0.000001 to 31536000 |
| max_delay | OUTBOX_MAX_DELAY | float seconds | 60 | 0.000001 to 31536000 |
| batch_size | OUTBOX_BATCH_SIZE | int | 50 | 1 to 2147483647 |
| poll_interval | OUTBOX_POLL_INTERVAL | float seconds | 1 | 0.000001 to 31536000 |

Accept integers or ASCII decimal digit strings for integer fields. Accept finite numbers and decimal strings including scientific notation for seconds. Reject booleans, nulls, other types, fractional integer inputs, nonfinite values, zero, negatives and out-of-range values before starting work. Use typed fields and pre-validation. Report field names and bounds without raw inputs. Unknown keys still follow the existing extra-ignore policy. Check effective settings explicitly to catch typos. Reject any top-level OUTBOX value in the process environment or dotenv (case insensitive, including empty or malformed JSON) before nested settings parsing. This closes a parent JSON override of individual prefixed values. Apply the check to actual startup sources and test Settings as well as OutboxSettings. Compose may substitute defaults for empty interpolations before application validation. The common Settings singleton means invalid values can stop any importing process, including migration tooling. Preflight every environment before rollout.

There was no old failure-limit field to conflict with 1–100. The older numeric settings are more permissive, including zero and unsafe floats. The microsecond minimum reflects timestamp precision, the one-year ceiling follows the project's existing webhook scheduling horizon independently, and the batch ceiling is a representation guard, not a capacity recommendation. Inventory and correct incompatible values first. If preserving zero-delay deployments is required, decide separately whether to allow zero base or cap with immediate retries and burst risk. No silent clamping. A cap below the base works from the first failure.

For prior count c in [0,N), failure k=c+1 schedules only when 1 <= k <= N-1 <= 99. Thus the unchanged helper converts at most 2^98 exactly to binary64. Even the largest allowed base times this factor is below 1.0e37, finite before min. The selected delay fits timedelta and UTC addition for operational clocks with at least one year of datetime headroom. Rounding to microseconds cannot overflow that range. No computation for N=1 or c>=N. No large legacy exponent or integer increment there. For N=20 the 19 nominal waits sum to 63 + 13 × 60 = 843 seconds (14 min 3 s) before failure 20. This estimates exposure for prompt repeated failures with continuous polling. Startup failures, outages before polling, transaction latency, clock skew and stalled awaits change elapsed time. A prolonged outage with returning errors can quarantine the entire active backlog.

### Relay protocol and state machine

Use N from the same immutable settings snapshot for selection and processing. Normal polling selects status=pending AND (attempts >= N OR available_at <= now()), oldest created first with ID tie breaker, bounded by batch size, FOR UPDATE SKIP LOCKED. Keep one independent session and one transaction through all sequential sends and flush/commit. Recheck c>=N first under the lock, even before payload validation. This includes future-dated exhausted rows without a migration-time budget, startup sweep or new scheduler. Rows outside the batch wait for subsequent successful polls. Quarantine requires a running poller and DB progress. Do not promise completion while startup topology, locks, I/O or commits are blocked.

| Durable source and condition | Work under lock | State if committed |
|---|---|---|
| PENDING, c>=N | Zero publish and delay calls, reason limit_reached | QUARANTINED with c unchanged, including 1024 and int maximum |
| PENDING, c<N, future due time | No selection | PENDING unchanged |
| PENDING due, c<N, ordinary handled failure k<N | Set c=k, safe last_error and next availability from UTC now plus existing delay(k) | PENDING deferred |
| PENDING due, c<N, handled failure k=N | Increment once, record cause, zero backoff calls | QUARANTINED with c=N |
| PENDING due, c<N, normal publish return | Set published_at and clear last_error | PUBLISHED, count retained |
| QUARANTINED, authorized redrive of current generation | Commit audit and reset described below | PENDING, c=0, generation +1 |
| QUARANTINED otherwise | No automatic selection | QUARANTINED |
| PUBLISHED | No selection or redrive | PUBLISHED |

No other transitions. A lower N affects every pending row on its next selection. Increasing N before a pending row is classified uses the new threshold. Increasing N after quarantine never reopens it. Drain all workers before policy changes and complete over-limit reconciliation before raising a limit if the earlier cut must be honored. Mixed settings cannot enforce a common cap.

For both quarantine paths set quarantined_at from clock_timestamp(), set quarantine_reason, replace last_error with a safe code, retain non-null available_at as inert and leave published_at null. For an existing exhausted row retain a recognized prior safe last_error when present, otherwise use limit_reached. Quarantine and count commit together. Never modify payment, logical attempt, webhook intent, event_type, payload, routing_key, payment_id or row ID. A payment with no delivery can remain PENDING indefinitely. A consumer may already have advanced it.

Require stored event_id, occurred_at, payment_id and attempt before constructing a relay event, with matching payment_id (compare normalized UUIDs) and original integer attempt 1. Check type(attempt) is int before coercion, rejecting booleans, floats and strings. The schema generates missing values and would otherwise silently create a new identity. A failure of this local check or model validation spends one handled cycle as invalid_event without sending. Preserve the raw row for separate repair. For otherwise valid payloads the current relay ignores event_type and forwards the stored routing key. Routine redrive is stricter. Outbox row UUID remains AMQP message_id, distinct from payload event_id. Do not use either as a deduplication guarantee.

### Evidence and unknown outcomes

Use only safe codes invalid_event (local validation), publish_failed (explicit unsuccessful disposition if reliably observed), publish_unknown (all other raised broker calls, including ambiguous serialization/transport failures), limit_reached (precheck). Do not infer the stage from the exception class. With no trustworthy negative disposition exposed, default raised calls to publish_unknown. Confirmed unsuccessful disposition does not rule out earlier effects.

Persist one sticky boolean publication_uncertain. Initialize existing rows conservatively true and new rows false. Set true on an observed unknown publish outcome and never clear it on later failures, success or redrive. False means no recorded ambiguity in committed observations. Every recovery still assumes a possible prior send. A lost DB transaction can erase any new evidence.

- Normal return follows the existing success contract. PUBLISHED means a normal return and DB commit. TD-008 remains open because a returned unroutable message may look successful. This decision covers handled failures only. A future return-aware change can map proven returns into the same failure transition without changing generation history.
- A rollback before commit leaves all batch rows at their previous durable values, including counts and uncertainty. Already sent messages survive independently. Crash, cancellation and lock loss can allow duplicates. Never count an exception during commit as proof of rollback.
- After an ambiguous batch commit discard the session and resume through a fresh locked database selection. Respect durable status and availability. If DB access fails, wait for normal recovery. Never retry from the in-memory batch or infer a send from PENDING or QUARANTINED. No claim of exactly-once delivery or hard cap on physical calls.
- TD-009 remains independent. Guard pre-send, terminal arithmetic and configuration as above. Leave the shared algorithm unchanged.
- No publish deadline is added. An indefinitely blocked await can hold every selected lock, delay earlier provisional updates, stall neighbors and prevent another poll or graceful signal shutdown. Other workers can skip those locks only while there is other work. Diagnose blocked sessions and broker connectivity, stop intake and coordinate controlled termination if necessary, then reconcile possible sends and DB state. The absence of a duration bound merits a separate follow-up. It does not contradict a bound on committed failures.

### Single-event administration

Use python -m scripts.outbox_admin with count, list and redrive subcommands. Trust only administrators with controlled host/container execution and existing authorized DB access to the intended environment. Restrict command access and DB privileges operationally. No application authentication or verified personal identity is implied. DB current_user records the effective role, possibly shared. Anyone with direct write privileges can bypass this protocol. Avoid arbitrary free text, credentials and payment details in arguments.

Redrive requires --outbox-id UUID (row ID), --generation nonnegative integer, --request-id UUID, --reason broker_restored|configuration_corrected|manual_reconciliation and --ack-possible-duplicate. These are operator attestations. Before requesting, inspect safe diagnostics, original routing and restoration, payment status and attempts, prior deliveries, retry queues and DLQ evidence. Absence of queued messages proves nothing about earlier consumption. An uncertain history requires explicit reconciliation and reason manual_reconciliation. The same duplicate acknowledgement is mandatory even when the flag is false.

1. In one READ COMMITTED transaction set a local 5-second lock timeout. Read the outbox row by UUID to locate its payment, then lock payment FOR UPDATE before locking the outbox FOR UPDATE, recheck linkage and reload current fields. No retained ORM snapshot for checks. Relay locks only outbox. If a parent is deleted or linkage changes refuse. Lock order follows parent before child. Never hold a DB lock for operator input.
2. Check request_id against durable audit before changes, including on command retry. Exact match on request_id, outbox_id, generation and reason returns the original receipt without changing current state, even after subsequent generations. Reject reuse with different arguments. For a missing live row first consult audit for a matching receipt. If a uniqueness race aborts, use a fresh read of audit and report only a matching receipt as success.
3. For a new request require QUARANTINED at the expected generation, generation below bigint maximum, original complete valid payment.created identity, payments.new routing key, payment PENDING with zero logical attempts and the acknowledgements above. Under the lock require manual_reconciliation whenever publication_uncertain is true. Unrecorded ambiguity depends on operator attestation. Reject unknown, PENDING, PUBLISHED, progressed, terminal, stale, malformed or unsupported cases without writes. Escalate for separate manual resolution. Never mutate the payload to make it pass. Payment locks cannot rule out in-flight deliveries.
4. Insert an audit snapshot of the exhausted generation and update the same row to PENDING, attempts=0, generation=g+1, available_at=clock_timestamp(), clear quarantine fields and last_error, preserve publication_uncertain and all identity fields. No broker call. Commit once. The normal relay may run immediately after commit. A receipt proves transition, not current eligibility or delivery.
5. Rollback leaves no audit or reset. With a lost commit response inspect the request from a fresh session. If unresolved report unknown and repeat only the identical command with the original token and generation. Reacquire locks before acting. A new request with an old generation never resets another budget. Two contenders for one generation yield at most one update and audit row. Exit 0 for committed or recovered receipt and successful reads, 2 for invalid or refused requests, 1 for known operational failure, 3 for unresolved commit. Never claim success on an unverified commit.

### Visibility

Require POSTGRES_ECHO=false and disable verbose SQL and broker payload logging in the operational environment. Emit a structured outbox_quarantined diagnostic only after transaction exit confirms commit. Buffer scalar snapshots until then. Include outbox_id, quarantine_reason, attempts, quarantined_at UTC, redrive_generation and publication_uncertain. Use the same fields for list, ordered by quarantine time then ID, with --limit 1–500 default 100 and optional exclusive --after timestamp,UUID cursor. Count reads the exact current number by status. Separate queries can see different snapshots. Re-run from the beginning for current inventory. Return JSON for scripted inspection. Redrive receipts include request_id, outbox_id, old and new generation and recorded time. Emit only coarse codes for batch failure or commit uncertainty. No raw exception strings, SQL parameters, traceback payloads, sensitive identifiers beyond operational UUIDs, URLs or secrets. No confirmed log on rollback or unknown commit. A crash may suppress logs after commit. The durable database listing is authoritative after restart.

At rollout, after incidents and during routine checks run count then list, escalate any nonzero count to the responsible operator, check pending age and worker activity separately, reconcile and redrive individual eligible rows, then verify receipt and subsequent status. No guaranteed notification, monitoring service or unattended replay.

### Schema and migration

One revision 0004_outbox_quarantine after 0003_webhook_destination_policy. Preserve app/db/base.py naming, app/db/models.py lower-case enum mapping and alembic/env.py advisory locking. Use PostgreSQL 18 transactional DDL, SET LOCAL lock_timeout='5s' and ACCESS EXCLUSIVE on outbox, with downtime planned for CHECK scans. Preflight expected labels, existing CHECK definition, nonnegative attempts and pending rows without published_at. Fail closed on drift or incompatible data. Do not repair business rows in migration.

1. ALTER TYPE outbox_status ADD VALUE 'quarantined'. PostgreSQL [ALTER TYPE](https://www.postgresql.org/docs/18/sql-altertype.html) requires commit before using the added enum value. Drop the verified old CHECK by frozen name op.f('ck_outbox_ck_outbox_outbox_status') and recreate under that name as status::text IN ('pending','published','quarantined'). All new CHECK comparisons use text, never bind the new enum value or issue quarantine DML in this transaction. No new enum-dependent index or default. The poller first uses the label after upgrade commits. No autocommit block or separate revision. A second revision alone would not ensure a commit under the existing environment.
2. Add quarantined_at timestamptz nullable, quarantine_reason varchar(32) nullable, redrive_generation bigint NOT NULL DEFAULT 0 and publication_uncertain boolean NOT NULL initially DEFAULT true then ALTER DEFAULT false for future inserts. ORM defaults match the final schema. Leave all preexisting fields unchanged on upgrade, including published rows. Add checks for attempts>=0 and generation>=0. Require either quarantined status with both metadata fields non-null, reason and non-null last_error in the four-code set, attempts>=1 and published_at null, or pending/published with both fields null. Make null checks explicit. Preserve original pending default, available_at, CASCADE FK and both indexes including ix_outbox_pending on (status, available_at) WHERE status='pending'. Inspect the OR query plan on a representative backlog before considering another index.
3. Create outbox_redrives, append-only by application convention. All columns NOT NULL. request_id uuid PK, outbox_id uuid, generation bigint CHECK >=0 and <9223372036854775807, event_id uuid, failure_count integer CHECK >=1, quarantined_at timestamptz, quarantine_reason varchar(32) checked against the four codes, last_failure_code varchar(32) with the same allowlist, publication_uncertain boolean, reason varchar(32) checked against the three operator reasons, db_role text DEFAULT current_user, redriven_at timestamptz DEFAULT clock_timestamp(). UNIQUE(outbox_id,generation). New generation is derived as generation+1. Copy the previous safe last_error as last_failure_code. No raw payload or error contents. Keep UUID references independent of cascading deletes to preserve historical receipts and existing payment deletion semantics. The locked CLI validates the live link at insert. Restrict audit writers to insert/read where operationally possible. No claim of tamper resistance. Each record preserves the closed generation's final count and diagnosis, not a per-failure trace. The current generation lives on outbox.
4. Migration failure before commit rolls back schema and revision together. If commit result is unknown, stop and inspect alembic_version, pg_enum, pg_constraint, defaults and indexes on a fresh connection. Resume only from verified 0003 or verified complete 0004. Refuse unexpected partial states and require reviewed forward repair. No blind stamp or retry. downgrade() refuses unconditionally before DDL, including on empty databases. PostgreSQL [enum limitations](https://www.postgresql.org/docs/18/datatype-enum.html) require type reconstruction for label removal. Any future reversal needs separate data-preserving design and approval.

### Rollout and rollback

1. Inspect settings, legacy counts including future availability, maintenance window, authorized operator and backup/recovery readiness. The current docker-compose.yml forwards four existing OUTBOX_ keys only. A host .env value alone does not ensure the new key reaches a container. Verify effective process configuration. Use the default or explicitly inject an identical environment through approved deployment tooling. No Compose change here.
2. Stop old relays and prevent restarts. Confirm no in-flight transactions or live old publishers. Reconcile forced interruptions before proceeding. Pause incompatible readers. Apply the migration, confirm revision, labels and constraints, deploy compatible readers and CLI, verify read-only count/list and command availability.
3. Start one new relay, inspect effective N and delays, backlog, exhausted pending counts including future rows, committed quarantine inventory, ordinary delivery and safe logs. Scale only identical versions and settings. Confirm reconciliation under successful polling. Verify redrive with synthetic data in isolation only. No mass replay.
4. Rollback means stop relay and administrative writes, drain and reconcile, retain expanded schema, events and audit. Use compatible readers, correct forward and restart only a compatible bounded relay. Do not start an old unbounded worker or silently requeue quarantine. Service interruption is possible. Pin both historical webhook migration round-trip test targets to 0003 to preserve their downgrade assertions. Exercise 0004 separately with populated webhook controls. No automatic schema reversal or proven deployment recovery is claimed.

## Alternatives considered

Unlimited retries and cooldown alone leave poison rows eligible. Terminal failure without an operator path strands pending payments. Reservation and fencing change transaction ownership and the meaning of attempts. Per-origin budgets and circuit breakers add separate policy. A single mutable redrive field loses earlier generations. A growing JSON history rewrites the hot row and complicates request uniqueness and queries. A separate append-only table gives atomic receipts and indexed generation uniqueness with one additional insert per operator action.

## Consequences and risks

The failure ceiling holds per generation for committed handled cycles under consistent configuration. DB failures can prevent progress. Unknown sends, duplicates, pending payments, stalled batches and mass quarantine remain possible. No automatic payment failure or webhook action follows exhaustion. Application-level access controls depend on existing administrative isolation. Historical errors already stored on untouched rows remain sensitive. Preserve the consumer retry channel, SkipMessage limitation and D2 follow-up. TD-008, TD-009 and TD-014 remain separate.

## Evidence and verification

M1 source and bounded probe evidence and M2 arithmetic and offline DDL checks are in the plan. Required product evidence includes isolated baseline N+1, concurrency and rollback barriers, a real broker delivery with injected ambiguity, repeated redrive generations, populated PostgreSQL upgrade and refusal tests, operational diagnostics and unchanged prior gates. The completed plan records M3 and M4 verification. See the [operator runbook](../operations/troubleshooting.md) for custody of ineligible events, rollout steps and receipt reconciliation. TD-015 tracks the separate publication deadline.

## Approval and supersession

The maintainer accepted M2 and authorized M3 on 2026-12-18. Acceptance records the architecture. Product verification and closure are tracked separately in the plan. No prior accepted ADR is superseded.
