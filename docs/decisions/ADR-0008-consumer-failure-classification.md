# ADR-0008: Classify payment processing failures by origin

Status: Accepted
Date: 2026-12-17

The maintainer approved the revised decision on 2026-12-17 after the initial origin preflight.

## Context

[TD-005](../plans/completed/2026-12-17-td-005-retry-policy.md) concerns consumer disposition. At baseline, `app/broker/handlers.py` scheduled recovery for SQLAlchemy and OS errors but rejected unrecognized ordinary errors immediately. Either can arise after a charge. An exception class alone cannot establish that an attempt committed or a call never occurred. The same lock configuration statement appears before the first DB call and again during commit reconciliation in `app/services/processing.py`.

## Decision

Use processing origin to classify ordinary failures. The processor supplies invocation-local evidence and the subscriber owns disposition. Never infer origin from messages, traceback text or nested causes.

1. Reject invalid headers and malformed deliveries through their existing boundaries. Reject InvalidPaymentAttempt only from the processor's own attempt guards.
2. Only a GatewayUnavailable caught at charge and deliberately re-raised after successful nonfinal commit authorizes the next logical number. Keep final technical failure and business outcomes on their existing normal return paths.
3. Every ArgumentError follows existing bounded infrastructure recovery when unresolved. No local construction exception permits early rejection. Apply commit reconciliation first whenever the exception occurred at commit.
4. Keep infrastructure failures on the existing same-number path. Give unresolved ordinary processing exceptions a distinct unknown reason and the same bounded recovery path. This includes ValueError, TypeError and RuntimeError without proven origin. Only the subscriber owns settlement. Treat accidental FastStream handler instructions escaping the processor as unknown faults so they cannot acknowledge unresolved work. Neither disposition creates a terminal payment. At exhaustion reject without requeue and retain durable state.
5. For any ordinary commit exception, roll back and consult current state in a fresh locked transaction as in [ADR-0004](ADR-0004-payment-concurrency.md). Missing, terminal or newer rows end processing. Pending at the same or earlier number and unavailable evidence require same-number recovery after cleanup. Never infer a gateway failure from a missing reply. Preserve cancellation outside classification, rollback, invalidation and propagation. Release transaction resources before handoff.

6. If both final rollback and session invalidation raise ordinary exceptions, resource release is unverified. This condition takes precedence over retry selection and exhaustion. Preserve the processing exception and its phase. The subscriber logs a critical cleanup_failed diagnostic and raises SkipMessage, leaving the source unsettled without a transfer, counter change or terminal write. Cancellation still propagates. A SkipMessage thrown by processing alone never grants this authority.

Keep mandatory confirmed publication, serialized channels, local fallback, counter lineage and delayed routing. No ACK on an unresolved transfer. No new NACK or immediate requeue path. No changes to broker topology, schemas, API, worker, outbox or publisher encoding. Log only allowlisted reasons, payment ID, attempt and validated counter. Do not expose exception contents or chained payloads.

## Alternatives considered

The original proposal rejected exact ArgumentError at initial text construction. Locked SQLAlchemy 2.1.8 constructed both constant expressions with a single NullType timeout parameter. Only a separate invalid bindparams call produced the exception. That operation is absent from the processor. A forced raise proves dispatch alone. The maintainer rejected initial_text/local_argument and accepted the risk of unnecessary but bounded retries. Class-only rejection could lose recoverable work.

## Consequences and risks

SkipMessage under REJECT_ON_ERROR leaves a prefetch slot occupied. It does not close the channel or schedule recovery. Redelivery depends on eventual channel or connection closure. Application recovery time is unbounded. Closing a shared channel affects all its unsettled deliveries. An additional dependency teardown exception could replace the skip signal. This decision covers double cleanup failure with normal subsequent dependency teardown.

Unknown failures may now consume three infrastructure slots and repeat an emulator call after rollback. Persistent ArgumentError can use the same bounded slots. Reused logical numbers do not cap physical calls. A committed result survives cancellation. Publication ambiguity, failed DLX forwarding, lost ACKs, stale source counters after crash and final commit before reject retain ADR-0004 limitations. Drain consumers before switching versions in either direction and reconcile uncertain or dead-lettered work before replay.

## Evidence and verification

The local acceptance run covered failures before and after a real commit, failed reconciliation, terminal and pending rows, cancellation, confirmed and uncertain publication, counter exhaustion and redelivery. FastStream 0.7.8 processes SkipMessage as a HandlerException before REJECT_ON_ERROR and issues no ACK, NACK or reject. The broker exposed one unacknowledged message with zero ready, then requeued it on test-induced channel closure. Identity and retry header survived. A terminal row skipped the gateway on redelivery. A pending row repeated the same logical attempt. See the completed plan for controlled fault boundaries and local evidence.

## Approval and supersession

The maintainer approved removal of the speculative local rejection and authorized subscriber-owned SkipMessage subject to source inspection and real channel-close evidence. Both checks passed. This supplements ADR-0004. Its three infrastructure slots (minimum 2, 4 and 8 seconds) apply per surviving lineage. Confirmed nonfinal gateway advancement alone starts a new logical number with count zero. Connection loss can restore an older source counter. A missing confirm can create multiple copies. ADR-0005 through ADR-0007 remain unchanged. D2 is deferred.
