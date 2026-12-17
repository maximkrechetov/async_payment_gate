# Plan: TD-005 Retry Policy

- Task ID: TD-005
- Status: Completed
- Created / updated: 2026-12-17
- Baseline: master 2e3e17426e4d1aba253fcfc2b974f38aa255ac9a
- Related issue / ADR / limitation: [Known limitations](../../engineering/known-limitations.md), ADR-0004 through ADR-0007

## Objective and acceptance criteria

Exact register row

| ID | Risk | Evidence and investigation |
|---|---|---|
| TD-005 | Medium: broad exception retry | `app/broker/handlers.py`: broad catch; assess permanent vs transient failures and actual ACK behavior |

The register row above is the original TD-005 definition. The revised criteria below were accepted locally in M4.

- [x] AC-1. Inject a one-shot failure after charge at delivery intent creation. Baseline rejects immediately. Require a confirmed same-number retry with incremented infrastructure count, rollback to PENDING/0 without a job, then one terminal payment and job. Inject a RuntimeError before and after real commit. Baseline misses locked reconciliation. Require a fresh locked read in both legs and no repeat charge for durable success. Record identical RED and GREEN invocations.
- [x] AC-2. Verify each permitted transient lineage at counts 0 through 3. Observe at most three confirmed infrastructure advances per uninterrupted lineage, no premature ACK, no logical advancement on infrastructure failure, no additional retry loop. Test resets only on authorized advancement.
- [x] AC-3. Verify success and decline each yield one terminal payment and one job under healthy duplicate processing. Final technical exhaustion yields FAILED and zero jobs. Unknown commit, gateway and publication cases remain recoverable without inferring failure. Cancellation propagates with no new application retry.
- [x] AC-4. Unexpected faults are visible with bounded reason codes. Zero synthetic secrets, URL, SQL, parameters, headers, payment body or raw exception sentinels in captured diagnostics including chained tracebacks. Verify dispositions with real subscriber.
- [x] AC-5. Preserve TD-001 through TD-004 functional contracts and applicable healthy profiles below, unchanged constraints, topology and API. Require scoped tests, full isolated gate, independent review and reconciliation of any failures or skips.

## Scope and non-goals

The approved implementation covers consumer classification and recovery only. M4 covers verification and documentation. No changes to TD-004, TD-006, TD-008, TD-009 or TD-014 implementation, response buffering, provider, topology or infrastructure.

Initial discovery found HEAD, local master and locally recorded origin/master matched. The maintainer subsequently confirmed TD-004 completed. Preserve equivalent 202 replay and conflicting 409 without replay header or writes.

## Current behavior and evidence

The inventory and preliminary comparison below describe the M1 baseline. The revised decision, M3 implementation and M4 acceptance record supersede the candidates for current behavior.

Read [lifecycle](../../architecture/payment-lifecycle.md), [messaging](../../architecture/messaging.md), [outbox](../../architecture/transactional-outbox.md), [delivery](../../architecture/webhook-delivery.md) and completed [TD-001](../completed/2026-12-07-td-001-payment-concurrency.md), [TD-002](../completed/2026-12-15-td-002-webhook-delivery-reliability.md), [TD-003](../completed/2026-12-16-td-003-webhook-ssrf.md) against source and tests. ADR-0001 to 0003 are Observed. Accepted [ADR-0004](../../decisions/ADR-0004-payment-concurrency.md), [ADR-0005](../../decisions/ADR-0005-durable-webhook-delivery.md), [ADR-0006](../../decisions/ADR-0006-webhook-destination-policy.md) and [ADR-0007](../../decisions/ADR-0007-idempotency-conflict.md) govern current behavior. Earlier post-commit webhook descriptions, unguarded PENDING check, mark_technical_failure and generic retry descriptions in instructions and skills are stale. TD-014 describes an older retry owner. Preserve instructions on safety and verification.

### Mechanisms and boundaries

Defaults from `app/core/config.py`. No global deadline. Cancellation escapes ordinary Exception handlers. No mechanism guarantees a global physical call cap across copies.

| Owner and trigger | Accounting, delay and deadline | Durable result, recovery, cancellation and diagnostics |
|---|---|---|
| G. `app/services/gateway.py` and `app/services/processing.py` under READ COMMITTED | One emulator call per eligible invocation, 2–5s delay, 10s deadline, 12s per lock, 5s pool. Logical 1..3 by default. Only committed nonfinal GatewayUnavailable advances via handler, TTL 2 then 4s | Refresh FOR UPDATE. Equal or next eligible, stale/missing/terminal skip, gaps invalid. Attempt and result commit together. Business outcome includes job. Technical final stores emulator error and rejects. Rollback on BaseException, invalidate on rollback failure, rethrow. Equal replay may repeat a call |
| I. `app/broker/handlers.py` processing SQLAlchemyError or OSError including built-in TimeoutError | Same event ID and attempt. payment-infra-retry-v1 missing means zero, integer 0..3 excluding bool, reject invalid/version conflicts. TTL 2/4/8s minimum, shared queue can delay forwarding | Header survives routed copies. No progress to FAILED. Exhaustion rejects to DLQ, possibly PENDING. Log ID, attempt and type. Fresh locked commit check skips resolved or advanced rows, otherwise propagates. No automatic ACK on cancellation |
| H. `app/broker/publisher.py` and _retry_with_fallback for G or I | Dedicated serialized mandatory persistent publish, positive Basic.Ack and return handling. Lock 5s, publish 5s, retirement 2s. Initial transfer plus remaining I slots with local waits outside DB. I after wait uses TTL zero and slot+1. G keeps gateway TTL and destination count zero | Source held until confirmation or reject on exhaustion. Returned message translated, ambiguous channel retired, cancellation retires during publish and propagates, lock released. Close errors logged by type. Lost confirm permits duplicates, crash restores source count. No proof of later DLX. Warnings include attempt/slot |
| W. `app/webhook_worker.py` and `app/repositories/webhook_deliveries.py` due or expired job | Independent polling 1s, five slots. Persist reservation before I/O, snapshot max 3 and base 1s, delays 1/2s, lease 30s. DB operation 5s, lock 2s, statement 3s. Two immediate guarded completion writes at most, no repeated POST for DB reconciliation | Claim uncertainty or failed ownership check prevents send. Live token fences job and payment projection. Expiry records UNKNOWN against consumed slot, backoff from lease or final FAILED. Success DELIVERED. Cancellation or unexpected TaskGroup failure leaves committed claims recoverable. Log type, outcome, duration |
| W transport. `app/services/webhook.py`, `app/services/webhook_transport.py`, `app/services/webhook_destination.py` | One signed POST at most per reservation. 5s operation/DNS, numeric TCP fallback shares connect deadline, 10s overall. Resolver capacity held until OS completion. httpcore retries zero | No separate counter. DNS phase timeout distinguished from possible send. Close stream on cancellation and propagate. Safe latest code only, no attempt history. Policy and permanent resolution stop early. Other failures reschedule or exhaust without changing payment outcome |
| O. `app/services/payments.py`, `app/repositories/outbox.py`, `app/outbox_worker.py` | Atomic payment/event creation, no API publish. IntegrityError rollback and replay lookup is conflict handling. Due pending SKIP LOCKED batch 50, poll 1s. Validation or publish Exception increments persisted failures, base 1s capped 60s, no limit or explicit relay deadline | Publish persistent message using row ID before marking published. Commit loss can duplicate, cancellation rolls back open work. Batch exception logs and resumes polling. last_error stores truncated raw text, a separate diagnostic risk. Malformed rows can recur indefinitely |
| Arithmetic | `app/core/retry.py` computes base times 2^(attempt-1) before optional cap for G/O. I uses fixed slots. W validates finite schedule up to 365 days via webhook_retry_delay | Pure calculations own no retries, storage, timers or logging. Overflow in O remains TD-009 |

`app/broker/core.py`, `app/broker/topology.py`, `app/consumer.py` declare durable payments/new, retry TTL to payments.new and reject to payments.dlq via payments.dlx. Retry message ID is event_id. Subscriber prefetch five, REJECT_ON_ERROR. Installed FastStream 0.7.8 matches uv.lock. Its acknowledgement middleware lines 95–114 ACK clean exit, apply RejectMessage options, skip cancellation and reject ordinary errors. Channel closure can redeliver unsettled work. Historical broker evidence in ADR-0004, no new live proof. Startup validates webhook schedule. Dependency construction and decoding can fail outside processor catch.

### M1 current and preliminary classification matrices

Read the last two columns as paired matrices. Keep means identical budget, recovery, disposition and compatibility. R means reject without requeue with safe diagnostic and DLQ intent, never a new FAILED write. Safety assumes the emulator and at-least-once delivery. A known response alone does not establish receiver effects.

| Signal | Knowledge, permanence, replay safety and utility | Current | Proposed for TD-005 |
|---|---|---|---|
| Success / business decline | Known terminal, no benefit to repeat | G commit SUCCEEDED / FAILED plus job, ACK | Keep |
| Temporary GatewayUnavailable | Known emulator failure, repeat useful | G advance after commit, final FAILED without job then R | Keep |
| Permanent technical gateway error | No distinct emulator signal. Repetition useless if proven permanent | Generic exception R unless matching I or G | Keep, no new provider contract |
| Deadline / unknown gateway result | Unknown effect, possibly transient, repeated physical call possible | TimeoutError uses I. Other unknown exception types follow actual class, generic R | Keep, never translate to decline |
| Invalid payload / attempt / header | Deterministic if validation fails, no retry benefit | Decode/validation error under subscriber reject policy, explicit R for bad numbers/header | Keep, test actual parser boundary |
| Unsupported event type | No type discriminator in `app/schemas/events.py`. Extra fields may be ignored, valid shape can execute | Outbox validates shape, routes by row key, consumer handles matching shape | Keep, no schema hardening |
| DB unavailable, pool/lock timeout, deadlock, serialization rollback | Often transient, useful after rollback, possible repeated gateway if already called | I for covered classes, e.g. 55P03, 40P01, 40001 when wrapped | Keep |
| Lost commit response | Unknown until fresh read, repeat only per ADR-0004 | Re-lock after SQLAlchemyError/OSError, resolved skips, pending same number I, failed check follows escaping class | Keep reconciliation first |
| Deterministic SQL generation / bad argument before execution | Known local failure, fixed inputs cannot recover, safe to stop | I even for ArgumentError | Candidate R earlier, require proof of origin |
| Permission denied / SQL syntax 42601 | Usually persistent until environment or code changes. Class alone insufficient, effect depends on phase | PermissionError and wrapped ProgrammingError use I | Consider R only for proven local permanent causes. Preserve DB policy pending approval |
| Configuration / programming faults | Stable input rarely recovers. Prior side effects may be unknown | Startup fails validation, runtime ValueError/RuntimeError R, SQLAlchemy/OSError families I | Keep generic R, narrow only agreed cases |
| Retry encoding before send | Known no send for this invocation, deterministic failure wastes waits | H wraps as unconfirmed | Optional R with local reason, no waits |
| Broker return, negative confirm, outage | Failed routing or admission, recovery useful if repaired | H, no logical change | Keep |
| Disconnect or missing confirm after send | Unknown admission, duplicate risk accepted | H, retire uncertain channel | Keep |
| External cancellation | Timing dependent, no inference about commit or delivery | Cleanup and propagate, broker close or W lease recovery | Keep |

### Webhook comparison outside TD-005

All rows retain current W policy in this proposal. U means UNSUCCESSFUL with bounded retry then FAILED. X means UNKNOWN with the same budget and terminal projection. Only a proven pre-send failure excludes receipt for that attempt. Repeating any possible send requires receiver deduplication by payment ID. The assessment column is input for TD-014 only.

| Signal | Current → proposed | Safety and potential value |
|---|---|---|
| 2xx | SUCCESS → same | Confirmed HTTP success, stop |
| 3xx | U → same | No following redirects. Stable redirect unlikely to recover |
| 400 / 422 | U → same | Malformed or invalid content usually stable |
| 401 / 403 | U → same | Credentials or policy need intervention |
| 404 / 410 | U → same | Provisioning may resolve 404, gone is stronger permanent evidence |
| 408 / 425 | U → same | Timeout may hide processing, later replay may help. Early-data rejection needs transport context |
| 409 | U → same | Conflict may mean duplicate or temporary contention, needs receiver contract |
| 429 | U → same | Throttling often temporary, early retries may amplify load |
| 500 / 502 / 503 / 504 | U → same | Bugs can persist, overload or upstream disruption may clear, effects uncertain |
| Other 5xx | U → same | 501/505 suggest capability mismatch, other codes need evidence |
| Connect failure or timeout | X → same | Often transient, pure pre-connect failure excludes send if independently established |
| Write/read timeout, reset, non-DNS deadline | X → same | Partial or completed send possible, temporary network recovery plausible |
| TLS certificate failure | X via translated transport error → same | Verification blocks send, persistent trust error unlikely to clear quickly. Generic type cannot prove cause |
| Invalid destination, SSRF denial | POLICY_REJECTED → same | Terminal security failure, zero POST |
| Distinct EAI_NODATA | RESOLUTION_FAILED → same | Terminal by policy, zero POST |
| EAI_NONAME, temporary resolver failure, capacity, empty answer, DNS timeout | U → same | Ambiguous or transient, no dial, retry useful |

HTTPStatusError retains status, HTTPError loses phase. PinnedTransport translates network, timeout, protocol and OS errors to TransportError and reconstructs a status-only response. Explicit status tables improve visibility but cannot resolve transport ambiguity. Domain outcomes retain security and uncertainty and drive durable scheduling. No Retry-After support. Future work would need an approved reason, bounded header extraction, delta/date parsing, clock skew and malicious input handling. Consider persisting max(existing delay, valid hint) in available_at, never sleeping under a lease. Reject invalid, past or excessive hints back to existing delay under an approved cap no higher than the 365-day schedule ceiling. No hint limit is approved today. Early HTTP termination would require separate approval to extend the failed-row check in `app/db/models.py` and migration for a distinct outcome with actual reservations, including mixed-reader and downgrade handling. Never fake exhaustion or reuse security codes.

## Proposed approach and decisions

### Root cause and alternatives

D1. The generic Exception handler already rejects. The earlier tuple in `app/broker/handlers.py` lines 105–112 conflates unrelated local errors and potentially recoverable failures. Synthetic direct handler probe with count zero and mocked successful publisher scheduled one same-number copy each for ArgumentError, PermissionError(13) and ProgrammingError without SQLSTATE (count 1, delay 2). RuntimeError produced RejectMessage and zero publications. This confirms reachability by injection, not production frequency or permanence of every instance. ADR-0004 explicitly covers DB failures. Treat narrowing as a compatibility decision.

D2. `app/broker/publisher.py` lines 63–88 wraps even local serialization in RetryPublicationError. Injected deterministic model_dump_json TypeError through _retry_with_fallback at count zero produced four encodes, zero exchange.publish calls, mocked waits 2/4/8 and final reject. No naturally failing valid event established. Earlier uncertain sends remain uncertain even if a later encode fails. This adjacent defect needs an explicit scope vote.

Other broad catches have distinct purposes. Processor BaseException handles cleanup. Commit catch reconciles state. Publisher close protects cleanup. Transport resolution resets phase and rethrows. Worker DB catches protect ownership and reconcile writes. Relay inner catch schedules O, outer catch protects polling. No indiscriminate removal. Cleanup failures could mask original errors, including cancellation, and require separate evidence. No confirmed new reset beyond accepted source redelivery limitations.

| Option | Correctness and explicitness | Maintenance and testing | Compatibility, cost and guarantees |
|---|---|---|---|
| Minimal conditions | Clear for one exact case, ordering fragile | Smallest diff, handler tests | Early R alters timing, low complexity |
| Retryable exception hierarchy | Explicit for owned signals, foreign wrappers need translation | More call sites and cause tests | Risk of obscuring timeout or reconciliation |
| Component classification function | Explicit narrow cases and documented default | Pure table tests plus disposition tests | Low cost, keeps G/I/H boundaries |
| Typed decision objects | Useful for multiple independent outputs | Exhaustive tests, more types | Excess for binary I/R, avoid duplicating W |
| Shared primitives with local policy | Consistent vocabulary, different evidence per component | Cross-component fixtures and maintenance | Coupling risk without demonstrated reuse |
| Central policy | Superficially uniform, phase and persistence differences remain | Large test surface and rollout | High complexity, risks merging counters and weakening security |

All six can be in-process with no dependency, persistence or migration requirement for consumer classification. Recommend the smallest local predicate for proven deterministic errors inside the existing tuple, keeping ambiguous cases on their existing paths. Avoid message matching, blanket SQLAlchemy subclass exclusions or a universal transient default. If proof needs phase information, first scope a narrow translation at the origin or defer that case. Optional D2 isolates encoding from network failure handling with a sanitized explicit reject. No new schema or transport fields. No final decision.

### Historical M1 RED candidates (use corrected M2 injection below)

- M1 suggested injecting at the processor boundary. M2 requires an observed origin before early rejection, and preserves the existing TimeoutError recovery case.
- M1 proposed injecting at first execute. M2 retains this only as an infrastructure control. Use session_factory and rabbit_url from `tests/conftest.py` with the actual subscriber as in test_consumer_infrastructure_disposition.
- D2 if accepted. Patch encoding only on the retry path after source decode, fake exchange, record sleep, 1s limit. Assert encode count 1 (baseline 4), no sleeps (baseline three), zero sends, safe R. Repeat through real subscriber with forced crash on attempt 1 and publisher-scoped encoder failure, 30s deadline. One gateway call, PENDING/1 committed, zero jobs/POSTs, zero retry sends, one DLQ source. Assert no accidental change to original event or authorization of attempt 3.
- Controls. Use integration marker and independent sessions, barriers and queue observations, bounded 90s per fault after setup. Check lock timeout, lost commit both ways, cancellation and reacquisition, same-ID lost confirm, return, failed fallback and count exhaustion. Assert message IDs, headers, TTL, source ACK versus DLQ and durable state separately. Validate malformed input and synthetic diagnostic sentinels through middleware. Existing `tests/test_payments_db.py` and `tests/test_api_payments.py` cover neighboring persistence and replay.
- W characterization only. Controlled SignedPost or local pinned test endpoint with 1s mock or 30s integration bound, synthetic resolver and TLS fixtures. For 410 and 503 repeated through default three reservations expect three calls today, redirects zero follow-ups per call, policy/permanent DNS one reservation zero sends, transport loss X. Inspect available_at, latest outcome, signature bytes and terminal projection. See `tests/test_webhook_transport.py`, `tests/test_webhook_destination.py`, `tests/test_webhook_delivery_db.py`. No external requests.

### Preserved acceptance profiles

Retain `tests/test_payment_concurrency_load.py` both duplicate-first and interleaved, two processes x five, pool 10+20 each, 20 equal plus ten independent, emulator 2–5s. Independent confirmed enqueue to gateway ≤15s, reserve ≥5 throughout each process, zero exhaustion, overlap or loss, 11 durable results, inspect leftovers and DLQ. Keep TD-002 gate of 30 ACKs before releasing delivery and 11 callbacks. Responsive fixture ≤1s. Two ready webhook workers x five deliver ten due jobs within 5s from poll barrier, one POST each, zero duplicate claims, exhaustion or idle transactions during HTTP. Expired final reservation fails with zero POST, independent progress within 5s of controlled poll.

Retain atomic outcome/job, reservation fencing, lease recovery and exact HMAC bytes. Apply current destination policy also to existing eligible jobs, leave terminal rows alone. Validate all addresses before connecting to numeric targets with original authority and verified TLS, no environment proxy or redirect following. Preserve only configured narrow development pins. Never bypass enforcement on rollback.

### Preliminary M1 implementation manifest and release

Main owner for `app/broker/handlers.py` and tests above in unit and Rabbit suites. Optional `app/broker/publisher.py` only for approved D2. Add DB-only cases in payments DB suite only if needed. Documentation candidates are `docs/architecture/messaging.md`, `docs/engineering/known-limitations.md`, `README.md` and this plan. Discuss separate ADR if narrowing accepted semantics. No other edits assumed.

Drain outgoing handlers before switching either way, close channels and transactions on forced stop. Keep counters, versions, queued copies and worker policy. Watch reject reasons, DLQ depth, pending rows and redelivery. Earlier rejection can strand a recoverable payment. Reconcile before any manual replay. Rollback restores prior retry behavior only for future processing. No automatic replay, data deletion or rollout authorized.

### M2 recommendation and decision boundary

[Accepted ADR-0008](../../decisions/ADR-0008-consumer-failure-classification.md) supplements ADR-0004. This revised section overrides historical candidates. Preserve TD-001 through TD-004 including 409 and equivalent replay. Exclude D2, TD-006, TD-008, TD-009 and TD-014.

D1 is loss of origin information. Preserve bounded recovery for every unresolved ArgumentError. Unknown failures and ordinary commit exceptions require RED evidence.

### Typed classifier and orchestration

- Use a pure mapping of the escaping exception and processor origin to a bounded reason. Keep the mapping in the handler if no separate abstraction is needed. Only an owned attempt guard or confirmed nonfinal gateway failure selects a special disposition.
- Record invocation-local evidence in `app/services/processing.py`. Reset on entry. Use attempt_guard, committed_gateway_retry, gateway_call, commit_unknown, reconciliation or other. Preserve exception types for callers.
- Mark the guard at the processor checks, gateway_call only around charge and committed_gateway_retry only after commit. Clear positive provenance on cleanup failure.
- Preserve decode and header behavior. Subscriber maps invalid_attempt to R, gateway_retry to G and all other ordinary failures to I. Keep publication outside the processing catch.
- FastStream HandlerException subclasses are ordinary Exception instances. The processor has no authority to settle a delivery. An accidental AckMessage, NackMessage, RejectMessage or SkipMessage from handle follows unknown recovery for its phase. Never forward it to acknowledgement middleware. Only the subscriber may issue its existing explicit reject. This distinction matters because FastStream 0.7.8 checks handler instructions before its REJECT_ON_ERROR default.
- Cancellation bypasses ordinary classification. When final rollback and invalidation both fail, the approved subscriber-owned SkipMessage path takes priority over all ordinary processing reasons and budget exhaustion. See M3.6.1–M3.6.7 below.
- Handler logs only fixed reason, payment UUID, validated attempt and count where available. Unknowns at error level, recoverable infrastructure at warning, invalid input at warning. No exception interpolation, class names from untrusted sources, SQL, payload, URLs, credentials or exc_info. Suppress exception chaining for controlled rejects and verify actual middleware output. Keep existing publisher codes and logs outside this change.

### M2 disposition and transaction matrix

Use G, I, H and R as defined above. A means clean return and automatic ACK. G and I mean ACK only after H confirms the intended route. At I count 3 or failed H exhaustion use R. R requests DLQ via reject(requeue=False), never an immediate requeue or explicit NACK. A rejection terminates this delivery, not the payment. U denotes uncertain effect. Columns specify baseline then proposed behavior. Classifier rows are ordered by positive evidence before family defaults.

| Origin and signal | Evidence, transaction and durable state | Current → proposed disposition | Reason or boundary |
|---|---|---|---|
| Invalid decoded body or header version/count | No processor writes, no gateway. Extra type field alone may pass parsing | R → R where subscriber validation fails, verify raw decode separately | framework / invalid_header |
| Owned guard + InvalidPaymentAttempt | No charge, rollback, unchanged | R → R | invalid_attempt |
| Successful nonfinal charge-failure commit + GatewayUnavailable | Known failure, PENDING/n committed, no job | G → G, publish n+1 count 0 | gateway_retry |
| ArgumentError at any origin | Possible external effects, reconcile if commit | I → I if unresolved | infrastructure or phase-specific unknown |
| Gateway deadline or any escaping ordinary charge error outside the GatewayUnavailable contract | U, rollback, no deliberate advancement | TimeoutError and OS failures I, generic R → I | gateway_unknown |
| Commit exception including RuntimeError, TypeError or misleading domain exception | U until rollback and fresh FOR UPDATE. Terminal, missing or newer skips. Pending with attempts ≤ n may have committed n | SQLAlchemyError/OSError reconcile today, others escape by type → reconcile all ordinary exceptions, A if resolved else I | commit_unknown if unresolved |
| Reread fails, including identical text construction error | U, release fresh transaction, no inference | By escaping type → I | reconciliation_unknown |
| DB statement, pool, lock, network or rollback fault including DBAPIError, OperationalError, IntegrityError, ProgrammingError, SQLAlchemy TimeoutError, CompileError, ArgumentError in execute, PermissionError, OSError | Roll back, possible prior effect. DB failure may be persistent. SQLSTATE alone never proves no effect | I → I | infrastructure_error for SQLAlchemyError/OSError outside higher priority cases |
| Other ordinary exception including ValueError, TypeError, RuntimeError, unexpected domain signals or unproven origin | Roll back, U after charge, no new job or FAILED from disposition | Generic R or misleading type-specific G/R → I | processing_unknown |
| Missing, terminal or stale valid event | Release lock, unchanged, no charge | A → A | skip |
| Success or business decline | Commit n and SUCCEEDED or FAILED with one delivery intent | A → A | business outcome |
| Final GatewayUnavailable | Commit FAILED/n without job before reject | R → R | gateway_exhausted |
| Retry return, missing confirm, outage or disconnect | No new DB work. U after possible admission, preserve destination and source count | H → H | existing routing warnings |
| External CancelledError during work, commit or H | Roll back open work, committed rows survive, prior effects U. Retire active ambiguous publish connection | Propagate → propagate, no automatic disposition, channel close can redeliver | lifecycle |

For any unresolved ordinary gateway exception use gateway_unknown unless explicitly caught by the emulator contract. For SQLAlchemyError/OSError after charge outside commit the infrastructure_error code selects recovery without asserting a known external result. Any mismatched domain signal defaults to processing_unknown outside the gateway/commit/reconciliation contexts. Never advance on a GatewayUnavailable raised by a database operation.

Enter reconciliation before the first recovery operation, including rollback. Restore commit_unknown if the locked read succeeds but leaves a pending eligible row and the original commit exception escapes. Use reconciliation_unknown if the recovery operation itself fails. A resolved reread returns False without classification. Record a sanitized commit recovery reason even on that path. An ordinary exception replacing cancellation during cleanup must never initiate a new transfer.

I preserves n and event ID with validated count c. For c < 3 publish c+1 with minimum TTL [2,4,8][c]. A failed initial transfer waits remaining slots locally, transfers I with consumed count and zero remaining TTL, G with its normal TTL and destination zero. Count 3 still permits the initial authorized G publication with no fallback slots. No added loops or sleeps. Check unacked source until confirmation, actual TTL forwarding and DLQ separately. Accepted loss and duplicate windows remain. No guarantee of loss-free DLX or exactly-once execution.

### M2 RED and acceptance addendum

AC-1 through AC-5 and healthy thresholds above remain binding with the corrected D1 injection. D2 has no required M3 gate. Use pytest-asyncio, controlled events, separate sessions, disposable containers, no external traffic and no arbitrary synchronization sleeps.

- AC-1. Use real processor, controlled charge and one-shot failure at enqueue_delivery. Verify no premature settlement and require the same logical attempt after rollback. Use the commit scenarios below. ArgumentError is a recovery control only.
- AC-2. At execute and reread repeat that exact exception. PermissionError and wrapped SQL syntax failures also stay I. Verify c=0..3, all TTLs, cumulative counts, no extra sends, positive mandatory confirms, lost confirm, fallback recovery/exhaustion and duplicate safety in live RabbitMQ within 90s per case. Check source settlement after channel closure, rejected source identity and DLQ routing. Verify nonfinal G reset only after commit and equal-number eligibility.
- AC-3. Inject one RuntimeError after counted gateway success at enqueue_delivery before commit. Baseline rejects immediately. Expect I, PENDING/0 and zero jobs after rollback, then same-number recovery with two physical calls total, one committed terminal result and one job. Gate the second call and inspect from a fresh session. Repeat with TypeError, ValueError and a misleading GatewayUnavailable. Bound to 90s. No worker running, zero POSTs.
- AC-3. Extend test_unknown_commit_outcome_is_resolved_on_redelivery with RuntimeError before and after real commit. Baseline lacks the fresh read. Assert a second locked read in both legs and independent lock reacquisition. Terminal commit yields one call, one job, A and zero publishes even at c=3. No commit yields I and eventual success with two calls at c=0, or R and unchanged PENDING at c=3. Cover committed pending n, failed reread and false domain signals from commit. Never authorize n+1 from these. Test final technical commit uncertainty under existing terminal-skip rule. Use 30s DB and 90s broker bounds.
- AC-4. Exercise cancellation during charge, commit, fallback and confirm with barriers, rollback failure plus invalidation, no application retry on cancellation, channel-close recovery and no stale provenance on processor reuse. Invalid header, attempt and malformed schema must produce no charge. Verify framework decode separately. Capture logs through FastStream with sentinel exceptions, require only fixed reasons and zero leaks. Unknown recovery must be visible even when exhausted.
- AC-5. Keep original tests and load assertions unchanged in strength. Include ADR-0007 equivalent 202 replay with current status and changed valid body 409 without replay header, new payment or outbox write. Require fresh review and check-all on the exact candidate revision with authorized isolated resources.

- AC-4 settlement control. Inject AckMessage from enqueue_delivery after one counted charge. In a direct test require processing_unknown and a same-number transfer. With a live subscriber, gate the publisher before confirmation, observe one unsettled source and zero early ACKs, then release and verify the confirmed retry and eventual durable result within 90s. Check NackMessage, RejectMessage and SkipMessage at the unit boundary. Inject AckMessage from commit on both sides of durable success and require locked reconciliation first. Contrast with the subscriber's own RejectMessage, which must reach middleware without invoking the classifier.

### D2 scope decision

D2 is deferred by maintainer decision. Local retry encoding errors consume publication fallback slots before exchange.publish. See the M1 evidence above. This separate publisher defect has its own confirmation contract and is independent of D1.

### M3 implementation manifest

| File | Purpose and proposed change | AC | Compatibility |
|---|---|---|---|
| `app/services/processing.py` | Record invocation evidence, reconcile any ordinary commit error, preserve cleanup | 1,3,4 | Same bool interface, lock and atomic job. A newly reconciled resolved commit returns False instead of propagating the original fault |
| `app/broker/handlers.py` | Pure typed classifier, reason logging and existing disposition dispatch | 1–4 | Changes only selected R/I decisions and prevents false G |
| `tests/test_unit.py` | Table tests, context-aware doubles and exact handoff assertions | 1,2,4 | Retain every prior assertion |
| `tests/test_payments_db.py` | Real rollback, post-effect, cancellation and ambiguous commit cases | 3,4 | No schema or fixture redesign |
| `tests/test_rabbit.py` | Real subscriber settlement, lineage, DLQ and sentinel checks | 1–4 | Disposable existing topology |
| `docs/architecture/messaging.md` | Document approved boundary and operator-visible recovery | 2,4,5 | Preserve existing wire contract |
| `docs/decisions/README.md` | Index ADR after authorization | 5 | No historical decision edits |
| `docs/decisions/ADR-0008-consumer-failure-classification.md` | Record actual decision status only on approval | 5 | Supplement ADR-0004 |
| `docs/plans/completed/2026-12-17-td-005-retry-policy.md` | Record decisions and evidence | 1–5 | M4 local closure |

M4 updated the registry and README summary. D2 and TD-014 implementation remain excluded. Drain consumers before switching versions in either direction. Verify release of active transactions, watch critical diagnostics and DLQ depth, reconcile unknown effects and avoid blind replay. No schema or topology migration, dependency upgrade or data rewrite is required.

## Approval record

| Decision / scope | Status | Evidence / date |
|---|---|---|
| Discovery, independent review and plan | Approved | Maintainer request 2026-12-17 |
| M1 acceptance, M2 design, ADR draft, TD-014 exclusion and preservation principles | Approved | Maintainer request 2026-12-17 |
| M2 results, origin-aware principles, unknown fallback | Approved | Maintainer 2026-12-17. Closure and M3 implementation conditional on preflight |
| Revised ADR-0008 and AC-1 | Approved | Maintainer 2026-12-17 removed unsupported local rejection. M3 continues after repeat preflight |
| D2 | Deferred | Maintainer explicitly excluded publisher encoding. Independent of D1 |
| Double cleanup failure | Approved | Conditional SkipMessage approval on 2026-12-17. Verified source and isolated channel-close redelivery |
| Isolated Testcontainers and temporary uv cache | Approved | Maintainer 2026-12-17. No deployment or release permission |
| M3 results and M4 closure | Approved | Maintainer accepted the post-cleanup candidate and authorized verification and local closure on 2026-12-17 |

## Execution milestones

| ID | Task | Owner / allowed paths | Dependencies | Status |
|---|---|---|---|---|
| M1 | Discovery, probes, review, validation | Main, this plan only | Baseline | Completed |
| M2 | Revised architecture and AC-1 | Main, plan and ADR-0008 | M1 accepted | Accepted |
| M3 | RED, GREEN and review | Approved manifest | Repeat preflight passed | Accepted |
| M4 | Verification and documentation closure | Main and read-only reviewers | M3 accepted | Completed locally |

## Verification matrix

| Acceptance criterion | Command / evidence | Result | Details |
|---|---|---|---|
| M1 D1/D2 | In-memory python -B probes | Passed | 1s deadlines, mocked boundaries, no broker, DB or network proof |
| M1 structure | uv run --offline --locked python scripts/tasks.py validate-ai | Passed | Temporary UV_CACHE_DIR, project .venv, exit 0, zero issues. Locked gate, direct probes used existing interpreter |
| M1 documentation | Local links, paths, git diff --check and direct whitespace | Passed | Exit 0. All 12 relative links and 33 unique repository file paths resolve. Direct UTF-8 plan scan found no trailing whitespace, tabs or extra/missing terminal newline. Git diff alone excludes untracked files |
| M2 documents | uv run --offline --locked python scripts/tasks.py validate-ai, links, paths, git diff --check and direct whitespace | Passed | Windows PowerShell, temporary UV_CACHE_DIR, locked project .venv Python 3.13.18, FastStream 0.7.8. Exit 0, zero AI issues. Direct python -B checks resolved 13 links and 36 paths in plan, 2 links and 2 paths in ADR. Both untracked files passed separate UTF-8 whitespace and EOF checks |
| M3.1 RED and M3.2 GREEN | Identical locked targeted pytest command below | Passed | RED exit 1 with four intended failures and two passing controls. GREEN exit 0 with six passed |
| M3.3–M3.5 | focused2.log | Passed | 56 passed, no skips. Docker post-check exit 0 with zero additional containers |
| M3.6 | Read-only architecture and code review | Passed | Original blocker resolved after conditional approval, repeated review and broker verification |
| M3.7 first run | gate.json and gate.log | Passed | Exit 0, 235 unit and 127 integration passed, no skips. Before two additional broker scenarios |
| M3.7 before cleanup fix | gate2.json and gate2.log | Passed | Exit 0, 235 unit and 129 integration, zero skips. Earlier candidate only |
| M3.7 after cleanup fix | gate3.json and gate3.log | Passed | 240 unit and 131 integration passed with zero skips, all nine task exits 0 |
| M4 AC-1 through AC-5 | acceptance.csv, gate3.json, selected.xml, ipv6.xml and supplement.xml | Passed | 13 evidence rows. See M4 for the native Windows limitation |
| M3.0 origin preflight | Locked AST probe and independent review | Blocked | Diagnostic exit 0. No valid initial ArgumentError trigger or qualifying RED |
| M3.0 document verification | Locked validate-ai, links, paths, git diff --check and direct whitespace | Passed | Exit 0, zero AI issues. Plan 13 links and 36 paths, ADR 2 links and 2 paths. See validate-ai.json and validation.log outside Git |

## Risks and open questions

Unnecessary bounded retries are possible for persistent faults. Repeated emulator calls remain possible after uncertainty. Preserve all healthy acceptance thresholds.

## Progress and decision log

- 2026-12-17. Architecture reviewer confirmed ADR-0004 constraints, load thresholds and TD-014 split. Code reviewer identified both medium-risk injection paths and checked installed ACK middleware. Security reviewer confirmed transport detail loss, separate medium TD-014 risk and the need for chained-exception sentinel checks. All three reviews were read-only baseline assessments. Findings incorporated above. No implementation review claimed.
- Windows PowerShell, project .venv Python 3.13.18, FastStream 0.7.8, uv 0.13.7. Git safe.directory supplied per command for sandbox ownership. Initial uv --no-sync version probe blocked by default cache lock. No global settings changed.

- 2026-12-17. M2 reconciled unchanged master and the sole untracked M1 plan. Independent read-only architecture and code reviewers identified the two text sites, synthetic-only construction case, false domain signals from persistence and missed generic commit reconciliation. Incorporated provenance, recovery controls and D2 separation. Reviews cover baseline and proposed design, not implementation.

- 2026-12-17. Independent rereview of both M2 documents identified an ambiguity about FastStream instructions. A blanket pass-through of HandlerException would permit an accidental AckMessage to settle unresolved work. Reserve settlement for the subscriber. Framework lifecycle handling outside handle stays unchanged. StopConsume and StopApplication have no legitimate origin in this processor. If injected as ordinary processor faults, they cannot authorize settlement or skip commit reconciliation. External asyncio cancellation still propagates. Clarified reason precedence on successful versus failed reread and added settlement controls. No M3 authorization.

### M3.0 blocking preflight on 2026-12-17

HEAD, master and locally recorded origin/master matched the recorded SHA. The two untracked M2 documents were the only changes. Reviewed the manifest, accepted ADR-0004 and proposed ADR-0008. The two production files, three test files and documentation list above remain the scope ceiling. Unknown recovery, separate counters, row locking, confirmed routing, atomic jobs, destination controls and ADR-0007 are compatible. No dependency on D2. The blocker concerns evidence for item 3.

The original fixed expression at `app/services/processing.py` lines 37 and 70 is `text("SELECT set_config('lock_timeout', :timeout, true)")`. At the first call Python constructs the clause before awaiting execute. Neither event nor timeout value, database, broker or gateway participates. No external effect or commit can originate in this expression. The second call occurs after an uncertain commit. An invocation-local marker could distinguish these two sites but cannot establish a real failure mode.

Locked SQLAlchemy 2.1.8 calls TextClause directly (_elements_constructors.py line 1870). Its constructor scans the literal (elements.py lines 2584–2593), yielding one BindParameter with key timeout and default value None. The type map resolves None to NullType. The invalid SQL literal branch does not run. Both source literals extracted by AST executed successfully. An exact sqlalchemy.exc.ArgumentError occurred only in the negative control calling TextClause.bindparams with an unused key. The processor never calls this method. No eligible deterministic trigger was established. Mocking text to raise would manufacture the condition. M1's injected handler evidence cannot justify a production rejection or serve as M3 RED.

Evidence directory outside Git is `C:\Users\User\AppData\Local\Temp\td005-m3-20261217`. Windows PowerShell, uv 0.13.7, temporary UV_CACHE_DIR, project .venv Python 3.13.18, FastStream 0.7.8. Source inspection recorded in preflight.log. Run `Get-Content -Raw "$ev/origin.py" | uv run --offline --locked python -B -` from repository root with $ev set to the evidence directory. Probe exit 0, output in origin.log. This is diagnostic evidence only. Docker sandbox access was denied. Authorized host preflight returned Docker server 29.9.3 and confirmed the local TD-004 IPv6 image. No containers, volumes or queues created. No cleanup needed.

Independent read-only architecture and code reviewers separately confirmed the origin gap. No implementation diff exists for M3.6. M3.1 through M3.7 remain unexecuted under the explicit stop condition. No failing assertion, message transfer, persisted payment change, RED-to-GREEN or check-all result is claimed. TD-004 reference only is 219 non-integration and 117 integration, zero skips with isolated Linux IPv6. No new runtime or CI evidence.

### Revised decision log

Repeated M3.0 Passed on 2026-12-17. Independent architecture review confirmed ADR-0004 compatibility and removal of the local rejection. Unchanged master SHA, no unrelated edits. Locked Python 3.13.18, FastStream 0.7.8, uv 0.13.7, Docker server 29.9.3 and TD-004 IPv6 image verified. validate-ai zero issues, git diff --check and both whitespace scans passed, 13/36 plan links/paths and 2/2 ADR links/paths resolved. M2 closed for M3.

Original AC-1. Reproduce each approved distinction RED on baseline and GREEN after correction with identical inputs. For a proven deterministic local error require one processing invocation, zero retry copies, one reject without requeue and no invented terminal state.

2026-12-17. Maintainer rejected the unsupported initial_text/local_argument branch after the evidence above. The revised AC-1 targets early rejection after possible effects and missed commit reconciliation. Existing invalid message rejection remains. No exception-text matching. D2 remains deferred.

### M3.1 through M3.6 evidence

Baseline 2e3e17426e4d1aba253fcfc2b974f38aa255ac9a, tests only. Command for red2.log and green.log in the evidence directory above

```powershell
uv run --offline --locked pytest -v tests/test_payments_db.py::test_unknown_commit_outcome_is_resolved_on_redelivery tests/test_rabbit.py::test_post_charge_failure_handoff
```

- The initial red.log run had a spy teardown error caused by the Annotated injection alias. Switched to the concrete RabbitMessage class before recording clean RED. red2.log exit 1, four failed and two passed. green.log exit 0, six passed. The two TimeoutError legs were passing controls throughout.
- test_unknown_commit_outcome_is_resolved_on_redelivery injected RuntimeError after actual PostgreSQL commit or after flush without commit. The committed leg propagated the missing reply instead of returning False. The rollback leg observed one locked read instead of two, with PENDING and no job. GREEN observed two locked reads and transaction release. Terminal commit needed one gateway call, rollback and redelivery needed two. Both ended SUCCEEDED with one intent. These are controlled reply failures using real transactions.
- test_post_charge_failure_handoff used a controlled successful charge and one-shot RuntimeError or accidental AckMessage at enqueue_delivery. Fresh locked observer found PENDING/0 with no job. Baseline actions were ['reject'] instead of [(True, 2, 4)]. GREEN observed the original event, count 1 to 2, four-second TTL request, publisher confirmation before two subscriber ACKs, gateway calls [1, 1], SUCCEEDED/1 with a job and empty queues. Real broker and DB, instrumented settlement methods, no outbound HTTP. No production outage simulated as a real network failure.
- Implementation uses FailureOrigin and a small pure _failure_reason helper. Only owned guard and committed gateway signals select special paths. Every unresolved ArgumentError uses the existing infrastructure slots. Ordinary commit exceptions require a new transaction and locked refresh. No fresh call inside reconciliation. D2 unchanged.
- focused.log exit 0, 54 passed, zero skipped. Added ArgumentError commit controls and test_commit_signal_cannot_authorize_gateway_retry covering committed terminal and pending rows with both successful and failed rereads. Verified direct counter/exhaustion, invalid metadata, publisher outage and cancellation cases. Scoped Ruff and mypy passed after correcting test instrumentation typing.
- Initial M3 reviews identified possible handoff before resource release. SQLAlchemy may detach its transaction reference before connection invalidation finishes. A subsequent session.close alone cannot prove release. M3.6.1–M3.6.7 below record the approved response and re-review.

### Extended verification and review follow-up

The same locked targeted command plus tests/test_payments_db.py::test_commit_signal_cannot_authorize_gateway_retry, tests/test_rabbit.py::test_consumer_infrastructure_disposition and tests/test_unit.py passed all 56 cases after adding live post-charge ArgumentError and exhausted RuntimeError scenarios. A count of 3 yielded a single reject, the original event and unchanged header in DLQ, PENDING/0, no delivery intent and one gateway call. No changes were made to TD-001 through TD-004 assertions.

Before the cleanup correction, cleanup.py used AsyncMock to inject ordinary execute, rollback and invalidate failures. cleanup.log recorded one rollback, one invalidation, one publication and a clean return. This proved the dispatch path only. A real PostgreSQL lock leak was not demonstrated. The later correction is documented below.

### Pre-cleanup candidate verification (historical)

Windows PowerShell, project .venv, temporary uv cache, locked dependencies and the TD-004 IPv6 fallback image sha256:a208a801f86c68ab6afa526f8820b8fd52945dfd180bb4de22d3facfe9d3f94b via WEBHOOK_TEST_IPV6_IMAGE. Ran `uv run --offline --locked python scripts/tasks.py check-all --json-report "$ev/gate2.json"`. Docker post-check returned zero additional containers against the preflight list. No shared resources were purged. Both suites passed with deprecation warnings. CI was not run. Local results apply to the uncommitted candidate on the baseline above. No changes to application or tests after gate2. The nine approved files match manifest.txt with SHA-256 hashes in the external evidence directory. Final document checks cover all four modified or new Markdown files. A disposition fix requires fresh review and another full gate.

### M3.6.1–M3.6.7 double cleanup follow-up, 2026-12-17

The maintainer accepted the earlier candidate results and authorized subscriber-owned SkipMessage subject to locked source verification and real redelivery. No change to broker lifecycle was authorized or needed for this limited behavior. Evidence is in the M3 directory above. pre-cleanup-manifest.txt records SHA-256 for the pre-fix candidate on 2e3e17426e4d1aba253fcfc2b974f38aa255ac9a. The handler hash was 95A18AC7EFE9B587DA4B7FB9C2B25D7BE47ACF0219A4E5DFD2956A6357C0D67C and processor hash was 084C82F9079BA2C2F3CDE5E8D98DA331B4F7D189718DFDDE8D98C90E4A36569D.

**Failure path.** A processing exception reaches final rollback. If rollback raises, invalidate is the secondary cleanup. If that also raises, the earlier candidate propagated the invalidation error as an ordinary processing fault. A source at count 2 would attempt transfer to count 3 with minimum delay 8s and ACK upon success. At count 3 it would reject. The healthy consumer channel need not close. Neither exception proves release of a database lock or rollback. The original delivery can be pending with a possible external effect, or already committed with a terminal payment and job. Only a fresh transaction can establish durable state.

**Locked semantics.** FastStream 0.7.8 rabbit/subscriber/config.py and usecase.py set no_ack false for REJECT_ON_ERROR. aio-pika 10.2.3 queue.consumer wraps an IncomingMessage and awaits the callback without a separate process/ACK context. aiormq 7.2.5 dispatches Basic.Deliver through its channel consumer and sends basic_ack, basic_nack or basic_reject only on explicit settlement calls (pamqp 5.0.0). FastStream exceptions.py defines SkipMessage under HandlerException and IgnoredException. Subscriber call_item.py rethrows ignored instructions. The subscriber AsyncExitStack in _internal/endpoint/subscriber/usecase.py installs acknowledgement outside critical logging. Logging recognizes ignored exceptions and returns False. At middlewares/acknowledgement/middleware.py lines 95–120 the HandlerException branch suppresses SkipMessage without calling any of the three settlement methods. This happens before the default rejection policy and also precedes ACK and NACK_ON_ERROR defaults. MANUAL disables that middleware. Rabbit ACK_FIRST already uses no_ack and cannot provide this guarantee. Cancellation is a separate BaseException path. The subscriber alone selects SkipMessage for failed cleanup. Ordinary processor-injected settlement instructions still follow unknown recovery.

**Production boundary.** RabbitBroker owns the robust connection and ChannelManagerImpl caches the configured subscriber channel with prefetch five. Broker stop cancels consumption and closes the connection, which closes its channels. Cancelling a subscription alone does not release an outstanding delivery. Connection loss or a broker-initiated channel closure can also release it. aio-pika RobustConnection._on_connected, RobustChannel.restore and RobustQueue.restore attempt to restore declarations and active consumers on unexpected loss. An intentional stop needs a new consumer start. No application timer, forced channel close or guaranteed reconnection is introduced. SkipMessage alone does not trigger recovery. All five slots can remain occupied indefinitely without a closure. Other unsettled work on the same channel may also be redelivered. A manual test close establishes broker behavior only. Unknown external effects and physical duplicates remain possible under ADR-0004. A separate failure of the dependency context manager's final close could replace the skip signal. That third failure is outside the tested boundary.

**Evidence.** Before the application fix, the isolated test_skip_probe.py using the same policy and mapped RabbitMQ management API observed unacknowledged=1, ready=0, channel open and redelivered=True with unchanged ID after explicit channel close (skip-probe.log). The regression command was

```powershell
uv run --offline --locked pytest -v tests/test_unit.py::test_double_cleanup_leaves_source_unsettled tests/test_unit.py::test_single_cleanup_failure_still_hands_off tests/test_unit.py::test_cancellation_survives_cleanup_failure tests/test_rabbit.py::test_double_cleanup_channel_redelivery
```

cleanup-red.log exited 1 with four failed and two passed. Both ordinary unit paths executed rollback and invalidate exactly once. Count zero attempted publication, count three raised RejectMessage. Both broker legs reached the forbidden publisher call. This publisher was a spy accepting the attempted transfer, not evidence of broker admission. The processor now marks double cleanup failure for this invocation, preserves the triggering exception and phase and bypasses transfer and exhaustion. Only the subscriber logs critical cleanup_failed and issues SkipMessage. Normal cancellation is re-raised. An ordinary failure after successful invalidation still takes bounded recovery.

The first GREEN attempt failed the critical log assertion because Alembic fileConfig disabled the handler logger in the test process. Restoring it with monkeypatch and waiting for the invalidation event preserved that assertion. cleanup-green2.log exited 0 with all six passing. The final suite additionally covers cancellation during rollback and invalidation. In both real subscriber legs, failed cleanup was injected, dependency teardown succeeded, management reported one unacknowledged and zero ready, and no handler ACK/NACK/reject or retry transfer occurred. The test closed the specific consumer channel. An observer verified redelivered, message ID, original event and infrastructure count 2, then explicitly requeued the inspected copy for a fresh payment subscriber. Only the recovered delivery was ACKed by the application. PENDING/0 with no job recovered to SUCCEEDED/1 with one job and two physical calls numbered 1. In the committed leg the real commit succeeded before a simulated lost reply, reconciliation rollback and final rollback both failed, then invalidation failed. SUCCEEDED/1 and its job survived, with only one physical call across deliveries. All three queues were empty after recovery.

Independent code and architecture reviewers found the prior blocker addressed. The integration observer now waits for the cleanup path before checking broker state. Residual teardown and channel limitations are recorded above.

### M4 local acceptance on 2026-12-17

Evidence package: `D:/Code/async_payment_gate-verification-evidence/TD-005/TD005-M4-20261217-181234-91b337fd/`.

The SHA-256 of manifest.txt identifies the tested M3 candidate as `652e163f156bb0a51a010393d9fb956c6365264bf8e307debee6e022d6fa4695`. All nine entries matched at M4 entry. Only documentation changed after comparison. The index was empty. final-manifest.txt records the final worktree. No dependencies, deployment assets, schema, public contracts, events, topology or AI infrastructure changed.

- AC-1. red2.log and green.log demonstrate the post-charge and ordinary commit regressions. Real transactions and real subscriber delivery were combined with controlled failures. The earlier rejected deterministic branch remains in decision history only.
- AC-2. test_handler_retry_policy, test_consumer_infrastructure_disposition and test_post_charge_failure_handoff verified same-number recovery, bounded slots, confirmed transfer and exhaustion. ArgumentError is a recovery control.
- AC-3. test_unknown_commit_outcome_is_resolved_on_redelivery and test_commit_signal_cannot_authorize_gateway_retry distinguish terminal, pending and failed reread states. test_commit_ack_signal added explicit before/after commit controls in an external harness. No immediate second gateway call on failed reread.
- AC-4. test_double_cleanup_channel_redelivery verified unacknowledged state and test-induced channel-close redelivery. test_safe_causal_diagnostics, test_invalid_input and test_cancel_transfer covered sentinel chains, subscriber validation and cancellation. The double cleanup limitation was accepted in M3. No new channel protocol.
- AC-5. test_healthy_consumer_load and test_healthy_webhook_worker_load retained the original thresholds. Named tests cover durable jobs, fencing, TLS, DNS, destination policy and idempotency conflicts. See acceptance.csv for exact cases and limitations.

The original task runner removed temporary JUnit files after reading them. The post-fix full gate remains the authoritative count. M4 captured new named evidence without repeating the full suite. selected.xml recorded 115 passes and one failure on native Windows IPv6 loopback. ipv6.xml passed that same case in the approved network-isolated Linux image used by gate3. supplement.xml recorded 16 passes outside permanent tests, including the reviewer's requested AckMessage commit cases. All M4 containers were accounted for after concurrent runs. RED log copies are redacted. Originals remain in the temporary directory.

Independent M4 architecture and code reviewers found no production blocker. The missing direct evidence was supplied. The remaining duplicate, counter restoration, stalled prefetch, third teardown failure and D2 risks are documented above. D2 is deferred because determining pre-send failure versus ambiguous broker admission is a separate publisher contract.

## Handoff

- Completed locally on master working tree over the recorded SHA. The approved publication scope is still empty.
- Await explicit maintainer publication approval. Hosted Quality and Integration have not run for this candidate. Both must pass on the current PR head before merge.
- Rerun plan validation on edits and all applicable gates on the future implementation revision.

## Closure

TD-005 resolved in scope locally. No staging, commit, push, PR, merge or deployment. D2 remains open separately.
