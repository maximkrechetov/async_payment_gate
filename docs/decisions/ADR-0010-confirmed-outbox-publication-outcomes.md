# ADR-0010: Confirmed Outbox Publication Outcomes

Status: Accepted
Date: 2026-12-21

## Context

[TD-008](../engineering/known-limitations.md) is confirmed on master 4e4a4247a196ec79bfef5bc065add1a3538e2606. The [plan](../plans/completed/2026-12-20-td-008-outbox-unroutable-publication.md) contains the traces, full regression matrix and approved manifest. At that revision app/outbox_worker.py:31-46 ignored the value of broker.publish. On RabbitMQ 4.4.0 an existing payments exchange without the payments.new binding returned 312 NO_ROUTE then ACK. FastStream returned a DeliveredMessage. On PostgreSQL 18.6 at 0004_outbox_quarantine a fresh reader found PUBLISHED with zero failures, no uncertainty, unchanged availability and payment PENDING/0. The isolated queue was empty. Polling skipped it and redrive refused. Healthy controls delivered once. Two independent disposable runs reproduced the defect.

## Decision

### Success and limits

Require persistent mandatory publication, enabled confirms, valid call correlation, intact mandatory return handling and a positive pamqp.commands.Basic.Ack. Only a successful batch commit makes PUBLISHED durable. A correlated return has priority over the trailing ACK. None, boolean, arbitrary truthy values, fake objects including spec mocks, unknown frames and silence cannot authorize success. Require concrete runtime types at the raw boundary, a positive integer ACK tag and valid protocol fields. A malformed result fails closed. Never accept a tag based on equality with a guessed application counter.

Under [RabbitMQ confirm ordering](https://www.rabbitmq.com/docs/confirms), compliant framing and complete correlation, that outcome supports acceptance by at least one queue. In the declared durable direct topology, the only application binding for payments / payments.new leads to payments.new. The API cannot verify exclusive bindings, ongoing retention or receipt by that queue. Extra bindings, exchange chains and [alternate exchanges](https://www.rabbitmq.com/docs/ae) can satisfy mandatory routing. No consumer ACK, gateway outcome, payment completion or exactly-once claim follows. Startup declarations on a separate broker cannot attest to later topology.

### Mechanism and ownership

Select **B + E with an outbox-owned FastStream broker generation**. A small typed boundary in app/outbox_worker.py returns one of confirmed, failed or unknown with a closed diagnostic category. Keep the existing FastStream event encoding. Construct a fresh RabbitBroker from the existing settings URL with an explicit default Channel(publisher_confirms=True, on_return_raises=False). Explicitly pass mandatory=True, persist=True, PAYMENTS_EXCHANGE, the persisted routing key and str(row.id). Preserve the validated event, including its UUID, payment ID, timestamp and logical 1. No regenerated business identity, retry headers, TTL, second send or application timeout. Only existing dependencies and public constructors, connect, publish, stop, connection close/closed and lifecycle notifications. Do not start subscribers or use app/broker/core.py's shared singleton. Do not access private channels in production.

Own configuration by construction. Check the descriptor and required public API capabilities before admitting work. Never accept a caller-supplied arbitrary broker in production. Invalid or unavailable guarantees block startup before selection. Do not infer confirms from persist, settings defaults or truthiness. A missing result despite configuration is unknown. A connection failure before selection spends no row budget. An established pre-send failure of a selected row follows the table below. No new environment settings.

Each run loop owns one generation at a time. A standalone publish_batch() owns a scoped publisher, closed on exit. Calls in parallel use independent owners and sessions. Never share an active owner between tasks. Bind the owner to its invoking task and reject re-entry before selection. No global worker lock. One sequential in-flight publish per owner. The database row lock excludes another healthy transaction from the same row, but cannot fence network responses, survive lost transactions or deduplicate redrive. Two independent workers can repeat effects without sharing a confirmation map.

### Correlation and evidence boundary

FastStream 0.7.8 rabbit/broker/broker.py:268-303,312-414 and rabbit/publisher/producer.py:205-235 forward the aio-pika 10.2.3 result unchanged. Its narrower optional confirmation annotation omits a returned message. Read raw result as object and narrow explicitly. aio_pika/exchange.py:204-260 documents DeliveredMessage. aiormq 7.2.5 channel.py:938-998 associates message ID with a channel-local monotonically allocated tag, then tag with a pending future, before enqueue. The send lock ends before confirmation. Lines 513-595 resolve a return using its message ID and replace the pending tag with a Returning marker. A subsequent ACK consumes the marker. Ordinary single and multiple confirms resolve the applicable pending tags. NACK raises DeliveryError. pamqp 5.0.0 supplies the frames.

Capture owner, generation and active invocation before await. Consume only the direct result of that invocation, while still current and without an observed intervening transport boundary. Reject stale or detached completions. Match an exact aiormq.abc.DeliveredMessage carrying Basic.Return, integer reply code 312, header.properties.message_id equal to this row UUID, exchange equal to payments and key equal to the one sent. Missing, malformed or inconsistent fields mean unknown. Basic.Return has no delivery tag (aiormq/abc.py:99-109). ACK has no message ID. The public association is the library's per-call future within this exclusive generation, never a global ID lookup or a callback race. Do not require a second result after a completed return.

Assume an unmodified trusted broker, intact message properties, standard ordered protocol and the verified dependency behavior. aiormq can log and discard an unmatched return internally before exposing an ACK. Public clients including raising mode cannot detect every such violation. No promise under corrupted framing, forged confirms or a broken client mapping. An observable mismatch fails closed. Requalify the stack on upgrades. Only diagnostics may instrument internal handlers.

### Lifecycle and outcomes

A generation is a unique owner-local broker instance and its connection, not an AMQP channel number, delivery tag or redrive generation. S means eligible for PUBLISHED on commit. F means publish_failed without adding uncertainty. U means publish_unknown and sticky uncertainty. R means cancellation escapes with rollback when the transaction is still open. One handled F or U spends exactly one slot on commit. No outcome changes a payment.

| Evidence and phase | Disposition and pending state | Owner action before another send |
|---|---|---|
| Invalid persisted event before publisher | invalid_event, no pending send | keep healthy owner |
| Proven local failure before entering publish, including known setup failure after selection | F, no frame enqueued | keep if untouched, otherwise retire |
| Current valid ACK | S, future settled | reuse |
| Correlated 312 then ACK | F, future settled, old tag marker absorbs ACK | reuse immediately, including same ID |
| Confirmed NACK including partial admission | U, failed future | retire conservatively |
| None, unexpected object, malformed or mismatched return, observed unmatched reply | U, cannot trust completion | retire |
| Missing reply with await still pending | no decision or committed increment yet | no concurrent use, await completion or cancellation |
| Channel error, missing exchange, transport loss after possible send, lost confirmation surfaced as error | U, admission unresolved | retire |
| Encoding failure inside opaque publish without origin proof | U even if an exception resembles validation | retire |
| Cancellation before touching publisher | R, no send | release scope, no new send |
| Cancellation while opening or sending | R, pending future may be cancelled after enqueue | invalidate synchronously, close before replacement, propagate |
| Close or robust reconnect observed during call | U if boundary seen before disposition, pending evidence invalid | retire, no transparent application replay |
| Idle close or reconnect | no row outcome by itself | discard generation before new admission |
| Late frame for retired owner | no independent accounting or success | old callbacks cannot activate a new owner |
| Same ID after ambiguity, rollback or redrive | evaluate a new invocation only | fresh owner after ambiguity, settled healthy owner otherwise |

Use synchronous generation-scoped on_close and on_reconnected connection notifications to invalidate the relevant owner, never to confirm a message. Recheck after await. No dependence on callback order. These callbacks do not observe every channel-only reopen. On a surfaced channel failure retire even without a connection callback. A transparent channel replacement between settled calls has no outstanding invocation to inherit. A successful robust transport restore does not authorize reuse of a tainted generation. A fresh underlay has independent tag and future maps. A transport change hidden by the library cannot splice an old future into the new channel. Treat surfaced errors conservatively. An already classified ACK or return survives a later idle close.

On retirement detach and mark unusable before any cleanup await. The owner retains one cleanup task, shields it from caller cancellation and joins it before admitting replacement. Call public broker.stop() and verify successful completion and closure of the retained connection. A failed or interrupted close is fatal even if a best-effort connection.close() later succeeds. aio_pika/connection.py:70-86 detaches transport before awaiting close, so is_closed alone or a successful second close cannot prove cleanup. RobustConnection.close stops its reconnection task (aio_pika/robust_connection.py:264-275). Discard the whole object. Never reconnect that retired instance. Cleanup completion opens no connection by itself. Use a fresh configured instance only for the next eligible row or future poll. No retry of this row inside this cycle. Await cleanup at shutdown. For cancellation detach immediately, propagate through the open transaction to release locks, then join shielded cleanup outside the transaction in the owner scope. Retain the same cleanup task through repeated cancellations. Re-propagate cancellation even if cleanup failed, with the owner poisoned. Cancellation during commit requires fresh durable reconciliation. For an ordinary ambiguous outcome require successful cleanup before sending a healthy neighbor within that batch. Do not leave an unobserved background task.

If closure cannot be demonstrated, poison the owner and stop the relay process. Do not continue via run's generic batch catch. No accumulation of retired resources. A partial connect may fail before FastStream exposes a connection handle (its base connect stores the result only after channel setup). Attempt stop and fail stop the process on unverified partial acquisition. This fatal path overrides ordinary pre-send F, which requires verified cleanup or no acquisition. Process teardown is the final containment boundary. No new owner in that process. An unsuccessful cleanup that aborts a batch can roll back all uncommitted observations. A stalled close can block progress. This safety rule needs no new deadline. Bounded shutdown is outside this decision.

### Integration with [ADR-0009](ADR-0009-outbox-quarantine.md)

Preserve a single batch transaction with FOR UPDATE SKIP LOCKED, existing ordering, due predicate, immutable settings and maximum committed failures N=20 by default, 1–100 inclusive. Already exhausted pending rows, including future legacy rows, bypass validation, sending, increment and delay. For a handled failure k=c+1 below N, defer with existing capped delay(k). At N atomically increment and quarantine with no delay. Retain prior uncertainty on every transition, including success and redrive. S retains count and clears last_error. Migration 0004 supports all four codes including limit_reached. Maximum scheduled k is 99. No new TD-009 path.

No additional physical send for a disposition, reconnection or cleanup. Crash, rollback and lost commit replies can erase evidence and allow duplicates. Discard the batch session and poll fresh durable state. Never count a DB exception as a broker failure. After binding repair, only due pending rows retry. Quarantine requires the existing duplicate-aware CLI and payment-first lock, valid event/route, pending payment at zero attempts, current generation, matching request UUID tuple and reconciliation reason when uncertain. Preserve idempotent audit receipt, atomic reset and generation increment. CLI never publishes.

### Persisted data and operations

Preserve current validation. PaymentService writes payments.new. Do not rewrite an unexpected stored key. A missing binding yields the same return rules. A matching unrelated route can produce a valid ACK. Treat this as a distinct integrity risk. A wrong returned exchange or key is U. Existing payment ID mismatch is invalid_event. A syntactically valid but substituted event UUID has no independent reference here. Additional key validation requires separate approval, legacy inventory, refusal and recovery tests since redrive already blocks invalid routes.

No mutation or replay of historical PUBLISHED. Pending payment can mean delayed, in flight or infrastructure recovery. Empty queues and a false uncertainty bit cannot prove loss. Individually compare retained broker traces, consume/retry/DLQ records, row/event identifiers, payment attempts, gateway and webhook evidence if available. Equality at attempt one may invoke the emulator again. Healthy locks serialize calls without preventing repeated sequential effects. Separate reconciliation requires maintainer authorization and audit.

Emit allowlisted structured observations with stage, category, row UUID when available, local publisher generation and applicable existing reason code. Categories include no_route, nack, unknown, unexpected_result, correlation_mismatch, retiring, closed, reconnected and cleanup_failed. Categories are diagnostic only. Never include body, headers, raw keys, exception text, URLs or credentials. Install the relay-only logging policy before settings and engine initialization, including imports that run before main, and retain it through loop shutdown. Scope this to the executable entry path, never application imports in other processes. Catch fatal startup and cleanup errors at the process boundary, emit a sanitized category and exit nonzero without a chained traceback. Keep cancellation semantics. Suppress unsafe dependency record formatting in the relay process, including aiormq unmatched message representations, reconnect errors and traceback chains. Account for direct dependency handlers, SQL echo to stdout and the asyncio exception handler. Test captured logs and subprocess stdout and stderr with synthetic sentinels, including startup, cleanup and unhandled task diagnostics. Do not alter consumer logging. Before commit label observations or proposed schedules only. Emit any committed failure record and existing outbox_quarantined confirmation only after transaction exit succeeds. Preserve inventory and receipt semantics.

## Alternatives considered

- B + E on the original shared singleton alone lacks exclusive lifecycle ownership. The selected variant isolates an entire FastStream instance and retains the existing encoder. This is the selected ownership boundary.
- A, isolated on_return_raises=True, produced PublishError. It still needs explicit ACK checks, trusted metadata and retirement. It adds exception-path classification without solving hidden unmatched frames.
- C, borrow TD-001 confirmation, serialization and retirement principles only. Direct reuse changes exchange, message ID, TTL, headers, deadlines and fallback accounting.
- D, direct dedicated aio-pika publisher, offers explicit channel ownership but duplicates encoding, connection recovery and wire compatibility. Whole-instance retirement through public APIs avoids private channel manipulation. Reconsider D if M3 cannot demonstrate isolation or containment.
- E alone cannot repair correlation. No shared messaging framework.

## Consequences and risks

Preserve [ADR-0004](ADR-0004-payment-concurrency.md) through [ADR-0008](ADR-0008-consumer-failure-classification.md), including webhook durability, destination policy, replay conflicts and origin-aware disposition. No added budget, migration, configuration, dependency or topology change. Increased connection churn after ambiguous calls, possible stalls during publication or close, mass quarantine and duplicates remain. TD-015 covers bounded duration and progress separately. TD-014 and D2 unchanged.

Drain old relays and verify no outstanding old publishers before enabling the new ones. Mixed versions can still lose work through old workers. Check bindings, alternate policies, consistent settings and quarantine capacity. Canary with isolated controls. Monitor backlog, oldest due age, unknown outcomes and inventory. Keep pending identities and budgets, quarantined rows parked and published rows untouched. On regression pause affected relays, reconcile in-flight work and repair forward. Never automatically restore the false-success publisher or downgrade 0004.

## Evidence and verification

M1 recorded a real NACK despite delivery to another matching queue. This is the basis for U. M2 observed repeated 312 returns, an ACK held by diagnostic instrumentation while a subsequent same-ID send reached the queue, distinct ACK tags, a closed channel after explicit robust reconnect, propagation of cancellation after delivery and a fresh same-ID duplicate after retirement. M2 also observed an unrelated binding satisfying mandatory routing. These are isolated transport experiments. See the linked plan for precise limits.

Require AC-1–10 in the plan: permanent baseline RED before code, routed and returned GREEN, committed failure boundaries, audited recovery, partial NACK and unknowns, lifecycle races, durable identity and commit ambiguity, concurrency, diagnostics and historical preservation, then unchanged compatibility gates. AC-6 requires executed broker and failure-injection evidence. Source review alone is insufficient.

### M3 implementation evidence

The relay checks public call signatures and the channel descriptor before selection and keeps all private instrumentation in tests. One owner guard covers the whole batch and a second excludes concurrent publication. Generation-scoped callbacks invalidate only their own broker. The owner joins its retained cleanup task through repeated cancellation. The executable installs safe record handling before application configuration loads. Structured publication and lifecycle observations are separate from post-commit records.

On the locked stack the permanent regression changed from PUBLISHED/0 to PENDING/1 without delivery. Independent ACK gates verified that the trailing ACK could not complete a subsequent same-ID send. Real NACK with partial delivery and a controlled publisher socket abort after delivery both required unknown-outcome accounting. Tests also injected a return on a retired channel, interrupted startup and failed cleanup. The plan records the remaining correlation and operational limits.

## Approval and supersession

The maintainer accepted ADR-0010 and authorized M3 on 2026-12-22. This decision refines the normal-return rule of ADR-0009. No rollout authority.
