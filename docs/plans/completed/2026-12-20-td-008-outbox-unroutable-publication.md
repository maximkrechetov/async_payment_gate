# Plan: TD-008 Outbox Unroutable Publication

- Task ID: TD-008
- Status: Completed
- Created / updated: 2026-12-23
- Baseline: master 4e4a4247a196ec79bfef5bc065add1a3538e2606
- Related issue / ADR / limitation: [TD-008](../../engineering/known-limitations.md), [ADR-0004](../../decisions/ADR-0004-payment-concurrency.md), [ADR-0008](../../decisions/ADR-0008-consumer-failure-classification.md), [ADR-0009](../../decisions/ADR-0009-outbox-quarantine.md)

## Objective and acceptance criteria

Prevent a mandatory return from removing an undelivered event from relay recovery. The ten release criteria below supersede the M1 draft. M3 evidence is tracked below. M4 local verification is complete. R numbers refer to the deterministic matrix below. Each pair requires positive and negative controls with real durable reads where applicable.

| ID | Guarantee and scope | Required evidence and controls | Accepted limits |
|---|---|---|---|
| AC-1 | No false PUBLISHED on a correlated unroutable send | R1 permanent baseline RED then identical GREEN, R2 routed control, queue and fresh DB reads | No inference from queue emptiness alone |
| AC-2 | Only current positive ACK under mandatory persistent confirms authorizes success | R2, R3, R10, R11, R19. Check flags, delivery mode, one delivery and invalid configuration refusal | No proof of a particular queue outside controlled topology |
| AC-3 | One increment per committed handled failure, none on success or rollback | R4–R7, R15–R16, counters, timestamps, zero final backoff, legacy no-call spies | No physical cap |
| AC-4 | Park at N, recover before N or by one audited authorized reset | R3–R6, R18. Compare request replay, conflict refusal, payment and generation | Requires operator action and DB progress |
| AC-5 | Known 312 adds no uncertainty, NACK and unknowns set it | R1, R7–R11. Real partial NACK and strict raw negatives | Lost uncommitted observations remain possible |
| AC-6 | No stale completion can authorize another send under the stated correlation assumptions | R3, R11–R14, R20. Actual broker barriers, cancellation, observed old closure and distinct fresh generation, cleanup failure injection | No bounded production close or detection of invisible protocol violations |
| AC-7 | Stable row/event/payment IDs, payload, route, logical 1 through retry and ambiguous DB outcomes | R3, R6, R13, R15–R16. Compare exact bodies and IDs, fresh commit branches | Duplicate physical sends possible |
| AC-8 | Locked row skipped, healthy neighbor proceeds after handled failure | R17 independent owners and sessions, exact send and lock counts, shared batch rollback control | Blocked I/O still holds batch locks |
| AC-9 | Preserve history, inventory and safe diagnostics | R18–R20, before/after snapshots, captured logs and receipt checks, no premature committed logs | No historical loss detector |
| AC-10 | Preserve TD-001–006, no weakened tests or thresholds | R21 and compatibility controls below, full gate 9/9, zero failed/skipped, reconcile existing 425 plus approved additions | Hosted acceptance separate from local evidence |

## Scope and non-goals

The maintainer accepted M1 and M2 and authorized M3 within the 11-file manifest. No changes to historical records, shared services, consumer behavior, upstream validation, deadlines, topology, dependencies or AI infrastructure. Publication and deployment remain separate.

## Current behavior and evidence

### Accepted starting point

One worktree D:/Code/async_payment_gate on master. HEAD, local master, origin/master and git ls-remote origin refs/heads/master matched the full SHA above. Clean status, empty index diff, no unrelated edits or synchronization. Git log and GitHub [PR 7](https://github.com/maximkrechetov/async_payment_gate/pull/7) identify the merge. The [post-merge push](https://github.com/maximkrechetov/async_payment_gate/actions/runs/50503796318) checked out that exact SHA in both job logs (line 107). Verified downloaded ZIP SHA-256 against GitHub metadata and read both JSON reports and logs.

| Evidence | Quality / unit | Integration | Total | Failed / skipped |
|---|---|---|---|---|
| TD-006 local M3 gate.json, 9/9 tasks | 260 | 165 | 425 | 0 / 0 |
| Hosted merge, job / artifact / passed | 155832715181 / 17315892451 / 261 | 155832714918 / 17316151755 / 164 | 425 | 0 / 0 |

Both jobs succeeded. Complementary deselections 164 and 261. tests/test_webhook_transport.py:257-265 marks the ::1 case integration only with WEBHOOK_TEST_IPV6_IMAGE (local Windows fallback). The publication readiness record confirms the same split on PR and branch runs. Counts and selection rule explain the difference, hosted summaries do not enumerate every node. Maintainer confirmed hosted acceptance. The [completed plan](../completed/2026-12-18-td-006-unbounded-outbox-retries.md) predates publication. ADR-0009 Accepted, registry Resolved in scope, TD-015 open. D2 remains open, no diff in publisher or handlers from 26cf71a.

Permanent root D:/Code/async_payment_gate-verification-evidence/TD-006/. Recomputed SHA256SUMS entries in M3-20261218-165530-93b1a8 (39), M4-20261219-211733-c714e9 (28) and publication/20261219-215327-8485c7 (49), zero mismatches. M3 gate-manifest.txt ed070eab0cd6b931c20b3793a7319bf5cdbcc933862363f9b73ef590f6c23984 and final-manifest.txt 6fa498fb292a817b6f1f8e343f4d2da3b1ad065a6812c3fba1ec3d8bacc2dee2 match the completed record. No repeated full gate.

### Registry and trace

TD-008, High, open. “Unroutable outbox message may be marked as published. Potential defect with a broker coverage gap.” Original impact: “With a missing or mismatched binding for the routing key, a returned message could leave the outbox marked published without reaching a queue.” The registry cites app/outbox_worker.py and app/broker/core.py. It requires isolated RabbitMQ and PostgreSQL, a valid event without matching binding, capture of return/confirm, queue and durable state. No separate fix criteria there. The experiment below establishes the defect independently. Older unbounded retry and consumer descriptions in AGENTS and skills predate the accepted decisions.

1. app/services/payments.py:27-50 flushes the payment, adds payment.created with payment ID, payments.new and JSON from app/schemas/events.py:10-14 (generated event UUID, UTC time, attempt 1), then commits together. Integrity errors roll back before replay checks. No publish in HTTP.
2. app/outbox_worker.py:94-109 calls app/broker/topology.py:33-52 with a short-lived broker for declarations, then enters the process broker from app/broker/core.py:5. Durable direct payments to payments.new, retry TTL via payments.retry back to payments, dead letters via payments.dlx. No alternate exchange declared. Startup failure precedes any accounting.
3. app/repositories/outbox.py:60-71 locks pending due OR exhausted rows ordered by creation and ID, limited, FOR UPDATE SKIP LOCKED. app/outbox_worker.py:22-60 checks the immutable limit first. Legacy exhausted rows go straight to quarantine. stored_event at repository lines 14-27 validates persisted IDs, aware time, matching payment and integer 1. It does not validate the route. Relay uses row.routing_key.
4. Worker lines 31-46 await broker.publish with persist=True, message_id=str(row.id), separate event_id. Exceptions inside publish set publish_unknown and sticky uncertainty. Validation errors set invalid_event. Any ordinary result sets published_at, clears last_error and marks PUBLISHED. Lines 48-60 increment failures and defer or quarantine only on the failure path.
5. Lines 63-91 hold one transaction across sequential rows, emit quarantine confirmations after commit and return selected count. Batch exceptions log a generic error. Fresh polls after restart see committed state only. Topology setup may restore a binding but never reselects PUBLISHED. Cancellation escapes Exception. See [outbox](../../architecture/transactional-outbox.md), [messaging](../../architecture/messaging.md), [lifecycle](../../architecture/payment-lifecycle.md) and [recovery](../../operations/troubleshooting.md).

### Installed path and comparison

Python 3.13.18. uv lock --check --offline and uv sync --locked --check --offline found no changes. uv.lock and installed metadata agree on FastStream 0.7.8, aio-pika 10.2.3, aiormq 7.2.5, pamqp 5.0.0, yarl 1.25.1, multidict 7.2.1, anyio 4.16.0, Testcontainers 4.15.0 and asyncpg 0.32.0. tests/conftest.py:27-94 uses floating image tags rabbitmq:4-management-alpine and postgres:18-alpine. The probe observed 4.4.0 and 18.6. uv does not lock these servers.

Installed references relative to .venv/Lib/site-packages:

- faststream/rabbit/broker/broker.py:107,203,263-271,312-414 accepts default_channel, uses connect_robust and passes mandatory=True, timeout=None by default. schemas/channel.py:21-27 defaults confirms on, on_return_raises off. helpers/channel_manager.py:45-84 caches channels per configuration and forwards both flags. publisher/producer.py:171-179,205-235 encodes the event via faststream/rabbit/parser.py:63-109 (codec, persistent delivery mode and supplied ID), looks up the exchange with declare=False and forwards the publish result.
- aio_pika/exchange.py:204-260 documents the returned message and invokes basic_publish. aiormq/channel.py:938-998 allocates a channel tag under lock, maps message_id to tag and tag to future before enqueue, cleans pre-enqueue failure and awaits confirmation after drain. Without confirms the result is None. aiormq/abc.py:145 and FastStream's optional frame annotation omit the observed DeliveredMessage.
- aiormq/channel.py:513-595,673-684 reads Basic.Return content, looks up message_id, replaces the pending confirmation with Returning, then raises PublishError through the future if configured, otherwise invokes callbacks and resolves with DeliveredMessage. A subsequent ACK for that marker cannot override the return. Ordinary ACK resolves the future, NACK raises DeliveryError. Multiple confirmations cover tags through the indicated tag. Missing IDs or unexpected tags may only log, late completed futures can be ignored. Same ID overlap can overwrite the map. The send lock does not serialize outstanding confirmations.
- aio_pika/channel.py:92-111,195-196 carries both flags into channel creation. robust_channel.py:95-196 waits for readiness, restores on eligible close or connection recovery, and reopens tracked state. Explicit shutdown differs from recovery. No automatic replay of failed sends or guaranteed rebind of the separate setup broker. A lost reply can stall or fail.
- The only other application publish is app/broker/publisher.py:25-92 from app/broker/handlers.py:55-95, lifecycle in app/consumer.py. TD-001 uses a separate non-robust aio-pika connection, cached retry exchange, serialized lock, confirms and on_return_raises enabled, mandatory persistent JSON, Basic.Ack required, event_id as message ID, retry header and per-message TTL. A returned PublishError becomes a transfer failure. Other errors and cancellation retire the connection to isolate late results. Lock and publish limits are 5 s, close 2 s. Recreate lazily. Handler waits for handoff, uses remaining 2/4/8 s fallback slots, rejects without requeue on exhaustion. Infrastructure preserves logical number, committed gateway retry advances it. The relay has no such transfer budget, timeout or source ACK. Reuse the evidence rules only. D2 covers pre-send encoding under the retry wrapper.

### Reproduction

External directory C:/Users/User/AppData/Local/Temp/TD008-0bcff065-b998-409a-a23e-5c3afe408fd1/ (local temporary evidence, retain separately if needed). From repository root, uv run --locked --no-sync python -u followed by the external script. probe.py exit 0. Fresh mapped ports, Alembic head 0004_outbox_quarantine, real settings N=20, batch 50, poll/base 1 s, cap 60 s. No consumers. Diagnostic wrappers recorded incoming frame handlers and public publish results without substituting outcomes. Awaited bind/unbind and synchronous queue gets, 3 s get timeout, 80 s async scenario limit. Private instrumentation is diagnostic only.

| Case | Wire and caller | Independent observation |
|---|---|---|
| A bound | ACK 1, Basic.Ack | one matching message |
| B same exchange unbound | Return 312 then ACK 2, DeliveredMessage.delivery Basic.Return | empty |
| C rebound | ACK 3, Basic.Ack | one matching message, same body and ID |
| Routed publish_batch | ACK 4, Basic.Ack | one delivery, PUBLISHED, count 0, uncertainty false |
| Unbound publish_batch | Return 312 then ACK 5, DeliveredMessage | empty, PUBLISHED, count 0, uncertainty false |
| Missing exchange through broker | ChannelNotFoundEntity | distinct channel failure |
| Closed aio-pika channel / refused local bound non-listening socket | ChannelInvalidStateError / AMQPConnectionError | lower-layer controls only |

A-C event 6e8589c6-d8c5-42a6-91f9-f5481590e896, message b89c93a5-6bc1-4a45-9e83-f2fe2d7e1174. Both relay rows came from PaymentService.create, selected once each, read in fresh sessions. On 2026-12-20 UTC, routed row 84b9aac6-fa9a-41d5-ae38-661bf37ebfb0 retained availability 12:39:56.203190 and published at 12:39:56.326641. Unbound row 9ddc6460-863c-4a82-b83a-dfaac0b9b9a6 retained availability 12:39:56.423298 and published at 12:39:56.452827. Both had null error, quarantine reason and timestamp, payment pending at zero. The unbound row failed repository redrive with ineligible_generation in a rolled-back session. Repoll selected zero. Root cause confirmed: a successful Python await carrying a negative routing disposition bypasses the entire TD-006 failure branch.

negative.py exit 1 during setup because RabbitMQ refused transient non-exclusive queues. nack.py exit 0 with durable disposable queues and 60 s async limit. Two matching bindings, one limited to one message with reject-publish. First publish ACK 1 reached both. Second generated a real NACK 2 and DeliveryError with Basic.Nack, yet the unrestricted queue received c465e2b8-d215-4614-a512-b8e2a9855932. No injected confirmation or resource exhaustion. This tests the publisher, not a second DB reproduction.

Review follow-up metadata.py exit 0 repeated both probes in fresh containers. The initial caller trace printed input IDs. This repeat asserted the actual returned header.properties.message_id, delivery.reply_code, exchange and routing_key. Both the direct publish (3bbad6a8-e874-4749-944e-f89f0c9902a6) and relay (198288e6-8c62-43cc-b3c1-1191772148ea) matched the sent ID, 312, payments and payments.new. The same incorrect commit and redrive refusal recurred.

### Publication outcome matrix

Each row describes one cycle. Send means possible broker receipt, route means positive queue routing evidence. S = committed PUBLISHED, count retained, sticky flag unchanged. F = one committed failure, deferred PENDING below N or QUARANTINED at N, flag retained. U = F with publish_unknown and flag set. R = rollback or no progress, prior durable state, no increment or new flag. ? = unknown until fresh DB read. Ordinary transitions assume commit. D/L columns assess duplicate and missing intended work risk including recovery, with earlier uncertain sends always possible. “park” requires operator recovery. P = probe.py, N = nack.py, W = worker/repository source above, L = installed stack above, T = existing tests/test_rabbit.py:850-938 inspected only. Observed, static, hypothesis and unknown refer to the specific evidence available.

| Origin and phase | Observable | Send / route | Today | D / L | Proposed | Evidence |
|---|---|---|---|---|---|---|
| Routed publish | ACK and queue get | yes / yes | S | low / other routes possible | S | P observed |
| Mandatory missing binding | returned message | yes / no | S | low / confirmed miss | F publish_failed | P observed |
| Return then ACK | marker consumes ACK | yes / no | S | low / confirmed miss | return wins, F | P,L observed |
| Broker rejection | NACK raises DeliveryError | yes / partial possible | U | yes / park | U | N observed, W static |
| Confirms disabled | None | possible / unknown | S | possible / silent | reject config, U if encountered | L,W static |
| Confirmation missing | pending or exception | possible / unknown | R or U | yes / stall | never S without proof | L hypothesis |
| Missing exchange | ChannelNotFoundEntity | command possible / no | U | earlier / park | U absent trusted disposition | P observed, W static |
| Encoder before enqueue | exception inside publish | no / no | U | earlier / park | preserve conservative U | L,W static |
| Invalid stored event | local validation fails | no / no | F invalid_event | earlier / park | same | W static |
| Closed channel before send | local error | no / no | U | earlier / park | U unless origin proven | P lower layer, W static |
| Channel closes after enqueue | error or wait | possible / unknown | U or R | yes / stall | isolate unresolved send, U on error | L hypothesis |
| Connection loss in flight | failure or hang | possible / unknown | U or R | yes / stall | same, fresh correlation | L hypothesis |
| Lost confirmation after acceptance | no result or error | yes / unknown | R or U | yes / stall | no inferred success | T injected analogue, actual loss unknown |
| Timeout after possible send | TimeoutError if raised | possible / unknown | U | yes / park | U, no new timer | W static, timing unknown |
| Cancellation during send | CancelledError escapes | possible / unknown | R | yes / delay | propagate, retire before reuse | W static |
| Broker ACK then DB rollback | DB failure | yes / conditional | R | yes / delay | fresh poll same ID | T,W static |
| Commit reply lost | generic batch error | possible / depends on send | ? S/F/U/R | yes / silent today | fresh read, never guess or double count | T,W static |
| Worker crash | no final observation | possible / unknown | R or committed state | yes / delay | restart from DB | W hypothesis |
| Reconnect | restore, error or wait | prior possible / unknown | next result or U/R | yes / stall | require fresh proof per send | L static, timing unknown |
| Concurrent workers | locks skip held rows | possible / per call | S/U/R per batch | yes after rollback / missed return | separate sessions and channels | W static |
| Concurrent same ID on one channel | tag mapping overwritten | possible / unreliable | false S possible | yes / silent | forbid overlap | L hypothesis |
| Late or unexpected response | ignored, logged or miscorrelated | possible / unknown | R/U or false S | yes / silent | isolate stale channel, U on detectable ambiguity | L static, runtime unknown |
| Extra binding or alternate route | ACK without return | yes / some only | S | possible / intended miss | S only within agreed topology assumptions | protocol, untested here |

## Proposed approach and decisions

### Accepted M2 decision

[ADR-0010](../../decisions/ADR-0010-confirmed-outbox-publication-outcomes.md) is the accepted decision for the exact classification, lifecycle and alternatives. It supersedes the M1 preliminary recommendations in this plan. The M1 outcome table above records discovery, including hypothetical cases. The maintainer directed strict confirmation and existing reason codes. Implementation uses B + E with an exclusive relay-owned FastStream generation, explicit confirms, persistent mandatory sends and a typed adapter. Reject bare success by normal return. Only a positive ACK associated with this invocation and a durable commit allow PUBLISHED. Correlated 312 is publish_failed, no new uncertainty. Ambiguous results including NACK are publish_unknown and sticky. Proven pre-send failures are publish_failed. Preserve invalid_event. No successful outcome clears earlier uncertainty.

The active call, owner generation and per-channel library future provide correlation. Validate the returned frame, code, message ID, exchange and persisted key. Never reuse an ambiguous owner. A completed return may reuse the channel while its old tag marker absorbs the trailing ACK. One owner per worker, one active call, separate scoped owners for parallel standalone calls, no global lock. Invalidate before cleanup. Retire the entire broker through public APIs after ambiguity or observed disconnect. Cleanup failure stops the process. Do not retry inside a cycle. No TD-001 publisher changes or new deadline. Preserve persisted key validation, including the risk of routing to an unrelated matching binding. No historical replay, new debt ID or reopening PUBLISHED.

### M2 evidence

Permanent root D:/Code/async_payment_gate-verification-evidence/TD-008/20261221-03a0d7cba4/. M1 contains 37 verified manifest entries plus SHA256SUMS (3C52CB1CC855F12EA80CDAFDED5A9CE75AA78AF78E252980B89A22A822589D9D). All 38 files matched the original TEMP files by SHA-256. No overwrite or deletion. Initial untracked plan SHA-256 3d5267a3c32811dc4555f73cec7d384910d7be6a6cd1d027960d5b54d68bc3f9 matched M1 final.log. Master, origin/master and actual remote still matched the accepted SHA with one worktree, empty index and only this plan.

M2 selection.py ran four pytest collections with the scripts/tasks.py:23-24 complementary marker expressions, with and without the accepted local IPv6 fallback. All commands exited 0. Its first literal comparison exited 1 because tests/test_unit.py:246 generates a UUID4 parameter per collection. compare.py validated and normalized only that one value. Both disjoint unions matched all 13 M3 collected.txt file counts and the same 425 normalized IDs (SHA-256 4e7a31e58b833d2edae15baf754489fade74e6cf66d27fe1483c2a33435e1ace). Only tests/test_webhook_transport.py::test_tcp_fallback_and_numeric_dial[::1] moved. Local fallback 260/165, native 261/164. M1 hosted logs at the exact merge revision show these marker commands, complementary deselections and zero failures/skips. No selection omission found. Hosted logs lack full executed node lists, so historical node-for-node execution cannot be independently certified. Retain both selected ID sets and actual per-case results with future acceptance, explain dynamic parameters and compare against approved additions. No repeated full gate.

M2 channels.py exit 1 deliberately retained as evidence: after two unbound returns, return 3 resolved while actual ACK 3 handling was gated. Same-ID delivery occurred before gate release, then ACK 4 resolved the next publish. A direct publish after explicit robust reconnect raised ChannelInvalidStateError. retire.py exit 0 repeated that sequence and closed the old instance. Cancellation after actual queue delivery propagated, the delayed real ACK was handled on the old generation, closure completed, then the same ID delivered again and received a fresh ACK 1. A separate unexpected key reached only the unrelated queue. Isolated raising mode produced PublishError. Both used RabbitMQ 4.4.0, FastStream 0.7.8, aio-pika 10.2.3, aiormq 7.2.5 and pamqp 5.0.0. The gates delayed actual library handlers, no counterfeit frames. Explicit reconnect is a controlled stimulus, not proof of all network races. M1 nack.log proves a real NACK despite delivery to another queue. No production lifecycle code or AC-6 acceptance yet.

### Related boundaries and compatibility gates

TD-009 still concerns shared arithmetic overflow at 1025. Under ADR-0009 the highest scheduled k is 99, exhausted rows bypass computation even when future-dated. Route failures must use that branch. TD-015 (Medium, open) covers blocked awaits holding locks and delaying shutdown. Correct interpretation of a completed call needs no timer. A bounded committed failure count bounds neither elapsed time nor progress. If isolation requires a deadline, return to M2 for separate policy before implementation. TD-014 and D2 unchanged.

Require unchanged [TD-001](../completed/2026-12-07-td-001-payment-concurrency.md), [TD-002](../completed/2026-12-15-td-002-webhook-delivery-reliability.md), [TD-003](../completed/2026-12-16-td-003-webhook-ssrf.md), [TD-004](../completed/2026-12-17-td-004-idempotency.md), [TD-005](../completed/2026-12-17-td-005-retry-policy.md) and [TD-006](../completed/2026-12-18-td-006-unbounded-outbox-retries.md) tests and thresholds from the completed plans and [ADR-0005](../../decisions/ADR-0005-durable-webhook-delivery.md), including these measurable controls:

- TD-001. One gateway call for healthy concurrent terminal duplicates, same-number redelivery remains eligible while pending, stale and invalid guards, bounded 2/4/8 infrastructure slots, confirmed retry before ACK and fresh locked commit reconciliation. Duplicate-first and interleaved each require 30 deliveries for 11 unique payments, zero lost payments, overlapping same-payment gateway calls or pool exhaustion, balanced checkouts and empty new/retry/DLQ queues. Both healthy profiles within 15 s confirmation to gateway for independent payments, 1–5 handlers and at least five spare base connections per consumer.
- TD-002. Atomic eligible terminal outcome and one durable webhook job, no job for technical exhaustion. Three default reservations, stale ownership fenced, expired lease recovered within budget. At most five checkouts per process, callback and notifier each within 1 s, ten jobs within 5 s of barrier release with two five-slot workers, no repeat healthy claims, no pool exhaustion or idle transactions during HTTP. Separately require expired final reservation FAILED without POST and independent progress at next controlled poll within the 5 s recovery harness after readiness. Require both processes to participate, one callback and notifier per payment, balanced checkouts and checkins and no DB failure samples (tests/test_payment_concurrency_load.py:309-320,460-479,539-553).
- TD-003. Preserve connection-time destination and DNS checks, numeric dialing, TLS hostname verification, proxy and redirect restrictions, zero forbidden connections and terminal policy rejection without another attempt.
- TD-004. Five validated fields including JSONB equality. Equivalent concurrent replay returns current 202 with replay header, conflicting valid input 409 without replay header or new rows. Preserve auth, validation and public schemas.
- TD-005. Preserve origin-specific gateway advance, unknown and ArgumentError bounded same-number fallback, fresh commit reconciliation, double cleanup failure with zero transfers and unsettled SkipMessage until closure. Five occupied slots can stall.
- TD-006. Preserve migration 0004 and downgrade refusal, settings precedence and bounds, skip-locked batching, all state and audit controls above, CLI receipts and operational recovery. No reduction in existing scenario coverage.

### M2 deterministic RED/GREEN matrix

This is a specification for M3. M1 and M2 probes do not count as permanent RED or AC-6 acceptance. First add only the permanent R1 test using the current relay entry point and real container broker. Verify R2 and readiness before accepting RED. Capture observed R1 status and count before failing the desired PENDING/1 assertion. Missing services, missing exchange, fixture errors, wrong queue or absent return evidence invalidate RED. Keep the same assertions on GREEN when adapting broker injection.

Common fixture for every applicable row: fresh Testcontainers PostgreSQL 18 with Alembic head and RabbitMQ 4, disposable application topology, no consumer except R21. Create one valid payment and row via PaymentService, pending with zero attempts, due, generation zero, uncertainty false, no prior errors. B is bound payments.new, U removes only that binding by awaited RPC, exchange remains. No parallel topology changes. Use unique isolated containers or serial fixture ownership. For every real send observe the raw result or exception, persistent mode, stable row UUID as message ID, exact event payload with logical 1, same payment UUID and persisted key. Use fresh DB reads and verify payment PENDING/0, zero webhook jobs and unchanged identity in every relay case. Count physical publishes separately from selected rows. No broker in pure injected controls.

Notation: calls/deliveries counts raw publish invocations and messages observed in intended queue unless explicit. Pk pending with failure count k, Qk quarantined at k, Sk published retaining k. F = publish_failed, I = invalid_event, U? = publish_unknown and sticky true. Otherwise uncertainty unchanged. P after failure requires NULL published_at, next due time within captured UTC bounds for existing delay(k), no quarantine. Q requires NULL published_at, safe code and timestamp, no further polls or backoff. S requires published_at, cleared error. Keep = same usable owner, replace = old closed before another send. Cancellation escapes. DB rollback restores all prior fields.

Use event barriers or awaited operations, never infer absence from a sleep. Bound fixture readiness at 90 s, each operation at 10 s and get at 3 s, default case at 30 s, multi-cycle/worker and reconnect cases at 90 s unless specified. Check absence by synchronous basic.get after confirmed disposition/barrier and drain expected messages then assert empty. Advance due times explicitly in the disposable DB. Always release gates, join tasks, restore bindings, close owners and observation clients, dispose sessions/engines and remove containers in finally. Verify original Docker inventory. Deadlines are harness limits only.

| ID | Setup, real action or controlled injection and synchronization | Calls / deliveries | Durable result and channel assertions |
|---|---|---|---|
| R1 | U after topology setup, real Return 312 and following ACK, fresh transaction | 1/0 | RED S0 false, GREEN P1 F false, keep |
| R2 | B real ACK and queue get, repoll | 1/1 | S0, repoll 0, keep |
| R3 | Use one worker generation across polls. U twice with same ID, hold processing of second real trailing ACK by event, restore B, start third after return, observe delivery before releasing old ACK | 3/1 | P1 F, P2 F, S2 only on third call's own ACK, keep. Gate ACK 3 independently. After ACK 2 handling and before releasing ACK 3, verify the third future is still pending |
| R4 | U for N=1,20,100, force due between cycles, inspect every commit and extra poll, 180 s per N | N/0 | P1 through P(N-1) then QN F false, no call N+1, keep |
| R5 | Due and future legacy c=N,1024,int max, B, repeat poll | 0/0 | Qc limit_reached, prior safe last_error retained, availability inert, no validation, acquisition for send, increment or delay |
| R6 | U N=1, restore B after quarantine, poll, authorized CLI redrive, same request replay, conflict, send | 2/1 | Q1 F, still Q1, P0 generation 1 and one audit, S0. No CLI send. Same IDs |
| R7 | Prior true, U then B on due retry, also Q at N=1 | 2/1 or 1/0 | P1 F then S1 or Q1 F, all true. Ordinary reason refused, manual reconciliation required |
| R8 | B plus second matching queue limited to one with reject-publish. Prime limited queue independently before binding to target. Real NACK, await both queue reads | 1/1 target, zero new limited | P1 U?, replace. Keep primer distinct. Repeat at N=1 for Q1 U? |
| R9 | B, injected proven pre-publish failure then opaque publish exception before delegation, separately invalid payment ID in payload | 0/0, 1/0, 0/0 | P1 F keep when owner untouched, P1 U? replace, P1 I keep |
| R10 | Raw injected None, True, bare AsyncMock, spec mock, truthy object, malformed ACK and unexpected return type, separate fresh cases | 1/0 each | P1 U?, replace. Invalid descriptor at startup instead gives 0/0 and P0 |
| R11 | Inject mismatching or missing ID, exchange, key, wrong code or stale generation at raw boundary. Separate pending future held at event | 1/0 each | P1 U? replace for results. Pending has no commit or second call, cancel and roll back to P0 |
| R12 | B cancel at lock barrier before publisher then independent retry | 0/0 then 1/1 | P0 released, S0. No committed failure, no stale owner |
| R13 | B hold actual ACK processing after delivery, cancel, release late ACK during cleanup. Retry same ID after old closure | 2/2 | P0 then S0 on fresh ACK only. Also hold an old injected return across replacement and assert it has no authority |
| R14 | Force public robust reconnect between sends, wait close notification and retirement. Separate mid-send transport loss gated after real delivery with surfaced error | 1/1 after idle replacement, 2/2 including due retry after loss | Idle S0 on fresh generation. Mid-send P1 U? then S1 true. No hidden replay. Confirm old instance remains discarded |
| R15 | B accept then inject rollback before commit, separately suppress observed ACK with post-delivery exception | 2/2 each including retry | P0 then S0 after rollback, P1 U? then S1 true for lost result. Keep settled ACK, replace on lost result |
| R16 | B or U, inject DB error before commit vs after real commit, discard session, poll again. For committed U verify delay first then pin available_at in future before polling | pre B 2/2, post B 1/1, pre U 2/0, post U 1/0 | Pre P0 then S0 or P1 F. Post S0 or P1 F, no immediate resend. No commit inference or false confirmed logs |
| R17 | Two rows, batch_size=1 per worker, deterministic creation order. First worker holds first lock at N-1, second skips it and processes second bound row. Use distinct stored keys and test-only isolated matching binding for healthy row. Also one sequential batch of size at least two with both rows and rollback variant | 2/1 per run | QN F and S0 once each, payment unchanged. On combined rollback both revert. Separate owners, no global serialization |
| R18 | Historical S0 plus parked and pending rows, run list/count and refused redrive for S, restart, inspect snapshots and receipts | 0/0 for S and CLI | Historical unchanged byte-for-byte, no new audit for refusal, only eligible pending selected |
| R19 | Unexpected stored key with no binding vs unrelated matching binding. Capture all diagnostic categories with sentinel secrets including library logging, commit and rollback | 1/0 vs 1/0 intended and one unrelated | P1 F vs S0, keep. No rewrite, no unsafe fields, no premature durable log. Invalid route Q refused on redrive |
| R20 | Inject stop/close failure, blocked close and second cancellation at cleanup barriers after ambiguous call, plus partial bootstrap failure | 1/0 with injected unknown, 0/0 bootstrap | No new owner while unverified. Abort uncommitted batch on fatal cleanup, P0. Propagate cancellation. Release gate for teardown. No orphan tasks |
| R20a | B cancel after delivery while close is gated, cancel again. Fresh session locks row NOWAIT before releasing close | 1/1 | P0, no old owner reuse. Failed first close followed by apparently successful second close remains fatal, never trust is_closed alone |
| R20b | Three B rows, first ACK, second injected ambiguous failure before delegation, then partial replacement setup without returning handle on third. Separate verified pre-send setup failure control | 2/1, third has 0/0 | Fatal run exit, all P0 rollback, duplicate possible on restart. Verified failure control commits S0, P1 U?, P1 F respectively |
| R20c | B force channel-only failure by deleting disposable exchange after setup, wait for real channel error, redeclare and bind before retry | 2/1 | P1 U? then S1 true on fresh generation without relying on connection callbacks |
| R20d | Isolated subprocess malformed synthetic settings before main, startup and cleanup exceptions, unsafe dependency records and SQL echo with sentinel values | 0/0 for startup, no extra sends on shutdown | Nonzero sanitized fatal exits. No raw fields on stdout, stderr or captured logs. No false committed events |
| R21 | Run existing TD-001 real confirmed retry, TTL/DLX, unbound retry and delayed confirmation tests and all retained TD suites | Existing exact fixture counts, no extra relay sends | Preserve existing assertions and deadlines, including 35 s full fallback diagnostic where applicable |

### Existing test boundaries

In tests/test_outbox_db.py:52-54 move the fake seam to the owner’s public raw publish boundary with explicit fake lifecycle, preserving all assertions. Successes needing an explicit real Basic.Ack with valid positive tag are test_committed_failure_limit:64-69 (healthy neighbor), test_configuration_change_and_success:124, test_relay_contention:191-198 (second row), test_redrive_contention:417 and test_cancel_between_lock_and_publish:482 (later retry). Preserve failures and no-call sentinels at 91,107,138,154,246,292,329,543. No permissive default for any raw outcome.

tests/test_unit.py:265-269 is an invalid-event no-call check. tests/test_rabbit.py:757-785,788-807,852-902,908-938 need relay-local broker factory wiring to the fixture URL before connection. Preserve Broken as an opaque raised call, lose_return as a real send then exception, commit hooks and real successful publication. Never let a retired instance be returned by the test factory. tests/conftest.py:105 still supplies SessionFactory. No alteration to shared fixtures or TD-001 doubles.

### Approved M3 implementation manifest

The nine tracked files and two task documents below comprise the complete approved scope. No additional paths authorized.

| Path | Change and boundary | Criteria | Review owner |
|---|---|---|---|
| app/outbox_worker.py | Local typed result adapter and exclusive owner, fail-closed configuration, safe retirement and relay-only diagnostics. Preserve selection and one batch transaction | 1–9 | Messaging and database |
| tests/test_rabbit.py | Permanent R1 before production, actual disposition, restore, lifecycle, NACK and commit controls, isolate test topology | 1–8,10 | Messaging and test |
| tests/test_outbox_db.py | Update five healthy doubles and fake seam, committed state, cleanup, concurrency, receipt and historical checks | 3–9 | Database and test |
| tests/test_unit.py | Raw type, metadata, cancellation, failure-origin, log and startup controls, no-call wiring | 2,5,6,9 | Test and security |
| README.md | Correct summary and operational limits only | 2,9 | Documentation |
| docs/architecture/transactional-outbox.md | Outcome and commit transitions | 1–7 | Architect |
| docs/architecture/messaging.md | Correlation and routing limits, preserve consumer policy | 2,5,6 | Messaging |
| docs/operations/troubleshooting.md | Drain, inspect, repair, forward recovery, no historical replay | 4,9 | Operations |
| docs/engineering/known-limitations.md | TD-008 evidence and scoped M4 resolution | 9,10 | Independent reviewer |
| This active plan and linked ADR | Existing task documents, decisions and evidence only, status by approval | 1–10 | Main agent |

A new logical channel owner is necessary to isolate concurrent calls and retire a whole FastStream broker. Keep it local, no new publisher module or shared abstraction. Use the already installed production Rabbit extra and its pinned transitive types. No changes to dependencies, uv.lock, configuration, migration, schema, topology, Compose, event schema, HTTP API, shared broker, CLI or AI instructions. Recheck installed type exports under strict mypy in M3. Any expansion requires approval.

### Rollout and rollback

No deployment in M2. Drain every old relay, resolve in-flight transactions and verify worker inventory first. Mixed workers retain the original loss window. Confirm bindings and alternate policies, consistent settings and recovery capacity, start corrected instances with new owner generations and monitor confirmed failure counts, quarantine inventory and oldest due age. Preserve pending budgets and identity, leave quarantine parked until authorized redrive, leave PUBLISHED untouched. On anomaly pause relays, reconcile in-flight work and repair forward. Automatic rollback to the old publisher is unsafe.

## Approval record

| Decision / scope | Status | Evidence / date |
|---|---|---|
| M1 discovery and this plan | Approved | Maintainer request 2026-12-20 |
| M1 acceptance, M2 discovery and proposal | Approved | Maintainer 2026-12-21, strict outcome constraints and no historical replay |
| ADR acceptance, final manifest and M3 implementation | Approved | Maintainer 2026-12-22 |
| M4 verification and closure | Approved | Maintainer accepted M3 on 2026-12-23. Publication requires separate approval. |

## Execution milestones

| ID | Task | Owner / allowed paths | Dependencies | Status |
|---|---|---|---|---|
| M1 | Discovery, reproduction and review | Main agent, this plan only | Accepted master | Completed |
| M2 | Publication decision, correlation and manifest | Main agent, plan and Proposed ADR | M1 acceptance | Completed |
| M3 | RED, implementation, GREEN and gates | Approved manifest only | Accepted decision and implementation approval | Completed |
| M4 | Independent review, evidence, docs and handoff | Approved scope | Verified M3 | Completed |

## Verification matrix

| Acceptance criterion | Command / evidence | Result | Details |
|---|---|---|---|
| Baseline | Git, GitHub logs, reports and manifests | Passed | Merge revision above |
| AC-1 discovery | probe.py | Passed | Defect reproduced, fix pending |
| AC-2 discovery | negative.py then nack.py | Passed | Setup failed first, corrected isolated control observed real NACK |
| M1 review | Four independent read-only roles | Passed | Findings addressed below |
| M1 structure | uv run --locked python scripts/tasks.py validate-ai | Passed | Exit 0, zero issues |
| M1 scope | External verify.py and Docker inventories | Passed | Exit 0, local links and paths, untracked whitespace, Git checks, no container delta |
| M2 baseline | git ls-remote, four locked collections and compare.py | Passed | Original literal comparison failed on random UUID4, verified normalized sets match |
| M2 architecture | channels.py, retire.py | Passed | First diagnostic exit 1 on post-reconnect publish, retirement control exit 0. No production acceptance |
| M2 independent review | Architect, messaging, database, test and security | Passed | Documentation findings addressed below |
| M2 final | validate-ai, validate.py and permanent hash verification | Passed | Exit 0, Git, direct whitespace, paths, links, container inventories and evidence |
| AC-1–10 local verification | uv run --offline --locked python scripts/tasks.py check-all | Passed | 9/9 tasks, 488 passed, no skips or failures. Hosted checks pending |

## Risks and open questions

Ambiguous calls may have delivered. Cancellation, crash and failed cleanup can undo the entire batch's accounting and uncertainty updates. External restarts can repeat sends. Blocking publication and cleanup have no application deadline. TD-015 remains open. Historical false successes cannot be reliably identified from current state. Preserve the accepted correlation assumptions and avoid mixed-version operation.

## Progress and decision log

- 2026-12-20: Verified merge, reproduced the defect and documented proposed criteria. Architect clarified trailing ACK isolation and invalid route scope. Messaging review led to the metadata rerun, correlation assumptions and dependency logging checks. Database review added migration defaults and legacy assertions. Test and database reviewers identified successful mock results requiring explicit ACK. Test review refined load thresholds and isolated broker construction. No M1 blockers. These are discovery corrections only.

- 2026-12-21: Maintainer accepted M1 and authorized architecture only. M2 proposal completed. Architect and database reviews distinguished verified pre-send errors from fatal partial acquisition, rollbacks and cancellation outside lock ownership. Messaging review required fail-stop on interrupted close even after a second apparent success and channel-only recovery tests. Test review added two ACK barriers, explicit batch sizes and deterministic availability. Security review expanded capture through import-time setup, direct dependency handlers, SQL echo and shutdown. All five found B + E compatible under the stated assumptions. Lifecycle correctness remains an M3 evidence gate. No production changes.

- 2026-12-22: Accepted ADR-0010 and M3 scope. Rechecked one clean master worktree apart from the two task documents, matching local, tracking and remote SHA, empty index, M1 and M2 hashes, locked environment and Docker doctor. Permanent RED before production changes: healthy control passed, 312 result, zero deliveries, PUBLISHED/0 with timestamp and no eligibility. GREEN after wiring the scoped owner: PENDING/1, publish_failed, false uncertainty, NULL published_at, eligible when due. Both keep payment pending at zero.
- 2026-12-23: Reconciled unchanged master and worktree after resumption. Implementation uses a per-task Publisher, full-batch re-entry guard, lazy exclusive generations and retirement with joined cleanup. Five successful doubles now supply actual ACKs. Failure injection and real broker controls are separate. See [ADR-0010](../../decisions/ADR-0010-confirmed-outbox-publication-outcomes.md).

### M3 review and verification record

Evidence root D:/Code/async_payment_gate-verification-evidence/TD-008/M3-20261222-32f5b899/. See red, green, focused, review-green and profiles logs and JUnit. First focused run had 96 passes and one failure because independent historical receipts survive fixture resets. Compare the receipt ID set before and after the operation. Architecture review exposed missing API preflight, same-task batch re-entry and incomplete observation fields. Four negative controls failed as expected before correction. Added signature binding, whole-batch ownership and safe stage/reason fields. Security review added asyncio exception handler coverage. The code reviewer found no separate blocker. Database, architect and security re-reviews closed findings.

Messaging and test engineers initially withheld AC-6 because a reconnect after ACK could not demonstrate loss with a pending confirmation, the repeated-return sequence was incomplete and an injected old return was missing. Added R3 variants, sticky retry before exhaustion, no-reply cancellation, pre-send cancellation with real retry, clean idle replacement, interrupted publisher socket and injected old return while a fresh ACK waited. The second focused run passed 106 cases, zero skipped. Both reviewers independently confirmed AC-6 against source and executed logs. Strengthened legacy assertions for timestamps and safe prior error retention before the full gate.

### AC-6 evidence

Actual 312 then ACK 1 and ACK 2 were independently gated on the same ID. The serialized channel reader reached the second gate after processing the first. The new confirmation future and batch were still pending with no premature durable success. Repeated with two returns and ACKs 2/3, and with previous uncertainty. The same row moved through P1, P2, S2 with one delivery. Actual partial NACK delivered to one queue and retired the publisher. Controlled socket abort while a real ACK was held produced AMQPConnectionError, P1 unknown and a second matching delivery on a fresh owner with retained uncertainty. An injected late return on the retired reader did not complete the new future. Cancellation before send and after delivery produced rollback. Blocked cleanup allowed independent NOWAIT row locking, retained one task through repeated cancellation and joined it before exit. Unverified startup and failed first close stopped actual polling, even with misleading closed state or successful second close. A real earlier delivery survived the failed replacement batch rollback. These controls demonstrate isolation under ADR-0010 assumptions, without a duration bound.

### M3 local acceptance record

M3.0–1 covered preflight, decision acceptance and permanent RED. M3.2–5 implemented exclusive publication and TD-006 integration. M3.6–8 covered GREEN, doubles and diagnostic isolation. M3.9 closed six independent reviews. M3.10 ran the final locked gate. M3.11–12 cover English documentation, scope, hashes and structural verification. Only this plan changed after the gate.

| Criterion | Local result | Executed evidence |
|---|---|---|
| AC-1 | Passed | R1 RED exit 1 and GREEN exit 0 with healthy control, fresh DB state and no intended delivery |
| AC-2 | Passed | R2, R3, R10–11 and R19 distinguish actual current ACK, invalid configuration, mocks and unrelated routing |
| AC-3 | Passed | R4–5 and R16 verify one committed increment, legacy no-send guard and rollback |
| AC-4 | Passed | R3–7 verify restored routing, limits 1/20/100, quarantine, request replay and audited generation reset |
| AC-5 | Passed | R7–11 preserve prior uncertainty. Real NACK delivered one target copy and zero new limited-queue copies, producing uncertain P1 or Q1 |
| AC-6 | Passed | Independent reviews and executed barriers above, R3, R11–14 and R20 through R20d |
| AC-7 | Passed | R13–16 preserve identity. Pre-commit rollback allows two deliveries, committed success prevents resend |
| AC-8 | Passed | R17 verifies independent sessions, parallel progress, sequential neighbors and atomic rollback |
| AC-9 | Passed | R18–20d preserve historical state and receipts. Synthetic secrets excluded from captured diagnostics including startup and cleanup |
| AC-10 | Passed | R21, profiles.xml, gate.json, gate.log, compare.log and executed.txt |

Gate exit 0 with 286 unit and 202 integration passes, zero failures or skips. All 488 verbose PASSED records match collection. Both local baseline sets are retained (260 + 165), with 26 and 37 additions respectively. The external comparison initially rewrote literal backslashes in parameter IDs. Rechecking the same execution with preserved parameters and only the generated payment UUID normalized found no omissions or extras. The accepted hosted IPv6 split remains 261 + 164 with historical per-case limits. No M3 hosted run. See scenarios.csv for the 25 controls, notes.txt for evidence boundaries and gate-manifest.txt and final-manifest.txt for the candidate hashes.

Supplemental profiles retained the original assertions. Duplicate-first and interleaved each processed 30 deliveries for 11 payments, with maximum confirmed enqueue to gateway times of 3.992 and 4.575 seconds. Both peaked at five handlers and five checkouts per consumer. Callback/notifier maxima were 31.6853/32.8577 and 23.9699/25.6189 ms respectively. Two five-slot webhook processes handled five POSTs each in 0.392 seconds total, with callback/notifier maxima 26.1578/28.5242 ms and peak checkouts five.

### M4 verification and closure

On 2026-12-23 the local, tracking and remote master matched the baseline. Verified 37 M1, 24 M2 and 54 M3 evidence hashes and all eleven M3 candidate files. Only this plan differed between the gate and final M3. Retained the locked gate without rerunning unchanged application and test files. The complementary selections deselected 202 and 286 cases. The 488 passing node IDs cover both disjoint selections, including every local baseline case.

The permanent RED and GREEN JUnit records and M3 chronology establish the sequence. No separate production digest was captured at RED. The same regression passed in the hashed final gate. Messaging and test reviewers independently passed AC-6 including trailing ACK barriers. The test reviewer accepted AC-1 through AC-10 and verified baseline preservation. Architecture review confirmed accounting, historical preservation and safe diagnostics. Added the requested alternate exchange checks, recovery escalation, single-relay rollout and evidence-preserving rollback to the runbook. No blocking findings remain.

Permanent verification and publication handoff are under D:/Code/async_payment_gate-verification-evidence/TD-008/M4-20261223-7bb47ab1/. See acceptance.md, final-manifest.csv, validation.log and SHA256SUMS. M4 changed documentation only. Existing residual risks and TD-015 remain.

## Handoff

- Current milestone: M1 through M4 completed. Local acceptance passed. Publication readiness is Ready.
- Next action: await explicit publication approval. Publication authorization, hosted Quality and hosted Integration remain Pending.

## Closure

TD-008 resolved in scope under ADR-0010. Mandatory unroutable returns no longer authorize successful publication. Historical investigation remains a separate maintainer decision. No publication or deployment.
