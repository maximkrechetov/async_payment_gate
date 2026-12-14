# ADR-0004: Serialize payment processing in PostgreSQL

Status: Accepted
Date: 2026-12-10

Approved architecture for TD-001. Local acceptance evidence was recorded on 2026-12-14.

## Context

TD-001 starts from repository baseline `7b0e7fde03bff6a15817de3e01981aefa908dc90`. At that revision, the consumer committed the attempt before calling the emulator. Two sessions could both read a pending payment, call the emulator and commit incompatible outcomes. The exhaustion path could also write a terminal outcome without a lock or attempt guard.

## Decision

### Transaction and finalization

For each delivery, open a transaction in its own session and read the payment by primary key using `SELECT FOR UPDATE` under PostgreSQL READ COMMITTED. Refresh any cached ORM state in the locked read. Check status and attempt eligibility while holding the lock. Keep the lock until the emulator result and the attempt are committed together. Roll back on infrastructure failure or cancellation and release the session resources before messaging recovery. After an ambiguous commit, consult current state in a fresh transaction before selecting the next action.

All consumer writers of a terminal outcome follow this protocol. Success and business decline write the terminal outcome and processed timestamp. An expected, nonfinal `GatewayUnavailable` commits the attempt with the payment pending. The last `GatewayUnavailable` sets FAILED and commits under the same lock, before rejection to DLQ. Remove the separate, unguarded technical finalization path. Missing, terminal and stale deliveries have no payment side effects. Initial payment creation writes PENDING and commits with outbox. Webhook delivery status uses a separate write after terminal commit on success or business decline. Webhook exceptions must not restart payment processing.

### Logical attempt rules

Validate the delivery number against the configured inclusive range from 1 through `max_attempts`. For a pending row with stored attempt 0, only attempt 1 is eligible. With stored attempt n greater than zero, n and n+1 are eligible within the range. Smaller attempts are stale. A larger jump is invalid. These guards apply before any gateway call or finalization. Disposition for an invalid delivery is a diagnostic and reject without requeue. Valid stale, missing and terminal deliveries are acknowledged. Keep worker attempt configuration consistent across versions and drain queued messages as necessary before changing `max_attempts`.

Equality is intentional. A legacy pending row with a positive attempt may represent a call that never started, completed, or failed. Redelivery may call the emulator again with the same number. After a known nonfinal gateway failure, a duplicate at that number may run before the next numbered delivery. A result from the holder of the current lock takes effect. Once a newer attempt commits, older deliveries skip. The configured limit bounds logical numbers. Physical call count can exceed that limit across redeliveries. This policy needs neither a completion marker nor a legacy backfill.

### Infrastructure retry protocol

Lock timeout, transaction rollback, database failure and publication failure do not advance the logical gateway attempt. A gateway deadline follows the infrastructure path when the emulator result is unknown. Only a committed nonfinal `GatewayUnavailable` authorizes publishing the next logical attempt. A successful or declined payment stays terminal even when webhook delivery or the separate webhook write fails.

The existing persistent retry publication, per-message expiration and retry DLX carry both gateway and infrastructure retries. For a processing infrastructure failure, publish a same-attempt copy with delay 2, 4 or 8 seconds, then acknowledge the source only after confirmed routing. The versioned AMQP header `payment-infra-retry-v1` carries the number of infrastructure retries consumed for that attempt along the delivery lineage. Missing on legacy and initial deliveries means zero. Preserve it on same-attempt retries and reset it when advancing the logical attempt. Reject malformed or out-of-range metadata with a sanitized diagnostic. The header accepts AMQP integers 0 through 3, excluding booleans. Reject unsupported versions and conflicting versioned headers. A redelivery flag supplies no count. The existing `x-death` describes broker dead-letter events and cannot independently count these two application retry types across republished copies.

For direct retry publication, the dedicated aio-pika channel uses persistent mandatory publication with publisher confirms and `on_return_raises=True`. The publisher requires a positive Ack and treats a negative confirmation, returned message, timeout, disconnected channel or missing confirmation as failed or uncertain routing. The consumer uses FastStream 0.7.8. The subscriber ACKs a clean return and rejects uncaught ordinary exceptions without requeue. Explicit ACK, NACK and reject are available. Cancellation bypasses automatic disposition in the acknowledgement middleware.

If the retry route or publisher is unavailable, it cannot reliably schedule its own delayed recovery. The fallback is to keep the source unacknowledged and retry the same intended publish locally, using the remaining 2, 4 and 8 second budget slots as applicable, with no database transaction open. A pending gateway retry keeps its already authorized destination attempt throughout this fallback. If a same-attempt infrastructure copy is eventually routed, carry forward the budget consumed by the fallback as well. Never acknowledge on an uncertain publish result. Exhaustion generates a sanitized diagnostic and rejects to the existing DLQ when disposition is possible. It does not mark the payment FAILED. No unbounded immediate requeue.

Accounting reserves the next slot for a same-attempt retry before publication. If the first publish fails, wait out the delay of that slot locally before retrying the transfer, using zero remaining TTL for that slot or the shortest supported expiration. A failed transfer after that local wait consumes the slot. Use the next slot if one remains. For example, from count zero, a successful initial handoff carries count one and TTL 2 seconds. If the handoff fails, a local reattempt after 2 seconds carries count one and no further intentional delay. If that fails, the local reattempt after 4 seconds carries count two. A gateway-advance publish keeps its normal gateway retry TTL, which is independent of local publication recovery delays. Its confirmed destination starts a new logical attempt with infrastructure count zero. Verify these accounting rules, TTL handling and ambiguity in real RabbitMQ before acceptance.

The header persists on successfully routed copies. Local countdown changes cannot update the unacknowledged source, and a process or connection loss can restore its previous count. A lost confirm can yield multiple copies. The available budget is per surviving lineage and best-effort across crashes. A strict global, crash-durable cap or guaranteed delayed recovery during a publisher outage would require separately approved durable coordination or a different broker design. A publisher Ack proves admission to the retry route when combined with mandatory return handling. It does not prove a later TTL/DLX forward to the main queue or a later terminal reject reached DLQ.

The shared retry queue can hold a short-TTL message behind a longer-lived head. Treat 2, 4 and 8 seconds as minimum eligibility delays. Tight deadlines would require a separately approved topology or scheduler. Verify that the expected retry queue owns the route. Mandatory publishing only proves that some matching destination accepted the message.

Locked aiormq correlates mandatory returns by message ID within a channel. Concurrent retries for the same event reuse that ID, so a dedicated retry publisher must serialize in-flight publications on each channel and retire a channel after an ambiguous outcome before reusing IDs. This preserves current message IDs. FastStream's publish call has no per-publish channel parameter. Use a retry-specific broker instance or a dedicated channel using the existing aio-pika dependency if needed. A unique transport ID per publication is an alternate proposal requiring approval. Verify simultaneous same-ID publications and a late return after a timed-out publish. Bound publication wait and time waiting for the publisher separately from the gateway and lock deadlines.

## Alternatives considered

- Lease and owner token shorten transactions and guard database writes. They require persisted ownership, recovery of expired work and a migration. Expiration can allow overlapping gateway calls.
- A session advisory lock spans separate commits at the cost of a pinned physical connection, explicit cleanup and a key convention. A transaction advisory lock ends at commit.
- Broker serialization can limit concurrency across independent payments. Message ID deduplication alone leaves a crash window around the gateway call and the first and retry publications use different sources of message ID.
- Provider idempotency and reconciliation are separate prerequisites for a real provider. They require a stable operation key, a documented retention period and an outcome lookup or a supported idempotent replay.

## Consequences and risks

The approved row lock serializes gateway calls while its database transaction remains healthy and guards terminal writes. Loss of the transaction can permit another call, including overlap with an emulator invocation that has yet to stop after connection loss. Processing has no exactly-once guarantee. There is an accepted window between the final technical commit and DLQ routing. A terminal replay skips processing after this window. Durable DLQ intent is outside TD-001. The existing post-commit webhook window remains TD-002.

### Failure matrix

| Trigger | Payment state and gateway effect | Delivery and verification |
|---|---|---|
| Concurrent duplicate, success or decline | One call and one terminal write under a healthy transaction, one webhook start | Waiting delivery sees terminal state and ACKs. Exercise both outcomes and a parallel independent payment. |
| Stale, malformed or skipped attempt | No call or status write | Stale ACKs. Invalid delivery follows reject and diagnostic disposition. Exercise zero, initial, equal, next, stale, gap and over-limit cases. |
| Nonfinal GatewayUnavailable | Commit current attempt and leave PENDING | Confirm and route n+1 before ACK. Equal replay may charge again. Exercise concurrent n and n+1. |
| Final GatewayUnavailable | Commit FAILED under row lock, no webhook | Reject to DLQ. Simulate interruption after commit and before reject. |
| Lock timeout, rollback or DB loss | No deliberate advancement or technical FAILED. An interrupted call can be repeated. | Same-number infrastructure retry under the infrastructure budget. Verify resource release and new-session state. |
| Cancellation or worker loss | Uncommitted transaction is rolled back when cleaned up. A committed outcome survives. | Broker redelivery after channel or connection close. Verify with real subscriber. |
| Lost commit response | Durable outcome may be terminal or pending. Inspect it with a fresh transaction. | Terminal skip. Pending follows the applicable retry path without inferring gateway success. Cover both server outcomes. |
| Nack, Basic.Return, disconnect or lost publish confirmation | Payment remains as committed. A lost confirmation can create copies. | Withhold ACK. Exercise bounded fallback, exhaustion, DLQ, duplicate copies and loss of the local budget on reconnect. |
| Failure after terminal commit before or during webhook | Terminal outcome remains durable. Webhook may remain pending. | Replay skips gateway and webhook. No TD-002 recovery in this change. |

### Rollout and rollback

Prevent mixed processing. Stop delivery intake for the outgoing version and drain active handlers before starting the incoming version, in either direction. For forced termination, close the consumer channel and end active database transactions before enabling the incoming version. Unacknowledged deliveries can return, confirmed retry copies can coexist with originals, and a pending emulator call may repeat. Record stranded or DLQ work for operational reconciliation. Account for queued copies carrying infrastructure metadata before rollback. The old consumer would treat them as normal payment events. Deployment requires separate authorization.

## Evidence and verification

Static broker evidence comes from `uv.lock`, FastStream's Rabbit subscriber configuration and acknowledgement middleware, and aiormq's `_on_return_frame` and `basic_publish`. RabbitMQ documents the ordering of [mandatory returns and publisher confirms](https://www.rabbitmq.com/docs/confirms#when-publishes-are-confirmed), [per-message expiration](https://www.rabbitmq.com/docs/ttl#per-message-ttl) and [DLX safety](https://www.rabbitmq.com/docs/dlx#safety). The M4 local gate passed 120 unit and 84 integration tests with zero skips. Live broker checks covered ACK, rejection, TTL, connection-close redelivery, concurrent logical attempts, mandatory returns and full infrastructure retry lineage through DLQ. Negative, missing and delayed confirmations were client-side injections after live broker acceptance.

- AC-1 uses disposable PostgreSQL and separate real sessions. Gate the first invocation at the gateway boundary. Start a second delivery of the same payment and observe it entering the gateway on baseline or waiting on its database backend lock after the change. Use bounded waits and release gates in cleanup. For conflicting outcomes on baseline, release A and wait for its commit before releasing B. Parameterize the fixed-path success and decline cases. Count gateway and webhook invocations, inspect persisted state from a fresh session, and let an independent payment finish while A holds the lock.
- AC-2 separately exercises attempt transitions, rollback, cancellation, connection loss and ambiguous commit (server committed versus did not commit). Verify original attempt across infrastructure failures, lock cleanup, durable state, reacquisition by another transaction and the accepted repeat-call window.
- AC-3 runs the actual FastStream router and publisher against mapped disposable RabbitMQ ports with isolated broker construction before imports. Exercise clean ACK, channel-close redelivery, TTL return, last-attempt reject, lost confirms, negative confirms, Basic.Return, counting/reset and exhaustion. Inspect queues, delivery metadata and persisted payments. Include retry-route admission and TTL/DLX onward delivery as separate observations.
- AC-4 retains HTTP replay with a different valid body, original current status, Decimal fields, the payment/outbox transaction, event payload and webhook bytes/signature. After targeted checks, use the repository `check-all` gate with authorized isolated Testcontainers and independent review.

### Healthy load acceptance

The healthy profile uses two consumer processes with five simultaneously admitted handlers each. It sends 20 total deliveries for one payment and ten distinct payments (30 deliveries, 11 unique payments), once duplicate-first and once interleaved. Each process uses a ten-connection base pool and twenty overflow connections. The emulator delay is 2–5 seconds, the gateway deadline is 10 seconds, the transaction-local lock timeout is 12 seconds and the pool slot timeout is 5 seconds. The payment subscriber sets prefetch to five and the harness observes active handlers in each process.

Measure independent-payment wait from its broker-confirmed initial enqueue to first gateway entry, with a separate admission-to-entry measurement to locate delays. Publish the burst promptly and record enqueue order, per-process allocation, prefetch, handler activity, row-lock waits and post-commit webhook duration. Use a responsive controlled webhook for the healthy load run. Measure checked-out connections per process, including lock waiters. Base reserve is ten minus checked-out connections, floored at zero. Require at least five at all samples or instrumented transitions, zero pool exhaustion, zero lost payments and zero overlapping same-payment gateway calls under a healthy transaction. Require each independent payment to enter the gateway within 15 seconds. In the healthy profile, zero lost means all eleven unique payments reach their expected durable terminal state; it also requires inspecting leftover work and DLQ. An intentionally exhausted fault case follows AC-3 and can leave PENDING in DLQ.

The healthy fixture returns one HTTP 200 per webhook and measures end-to-end notifier duration up to one second per payment. An overrun is reported as an invalid fixture run and its observations are retained. Measure event and gateway-entry timestamps on comparable clocks and account for enqueue occurring before receipt of its confirmation. Report the two profiles separately.

With one connection per admitted handler and no extra checkout, five handlers fit the base reserve. All ten slots can still be occupied by duplicates. Row-lock release and handler release occur at different times, and a broker or webhook stall can consume the 15-second margin. The 12-second lock timeout, separate 5-second pool timeout and 10-second gateway deadline do not establish a 15-second enqueue-to-entry bound. Artificial sleeps are unnecessary for the functional race. Measure the healthy profile with real emulator delays and keep separate fault tests for timeouts and retry. If the profile fails, retain measurements and report the unmet criterion. Per-payment admission control is outside scope.

In the fault profile, a burst of equal-attempt duplicates can keep the payment PENDING through repeated five-second gateway failures. Waiting handlers time out and may pick up more duplicates before reaching independent payments. Their wait can exceed 15 seconds while the database reserve remains healthy. The 15-second threshold applies only to healthy runs. Bound fault tests with scenario-specific deadlines. PostgreSQL `lock_timeout` applies to individual lock acquisitions. Record the end-to-end locked-read wait separately.

### Implementation manifest

- `app/services/processing.py`: locked transaction, guarded attempt and terminal writes, separate post-commit webhook handling.
- `app/broker/handlers.py`, `app/broker/publisher.py`: failure classification, explicit dispositions, strictly checked retry confirmation and approved budget protocol.
- `app/db/session.py` and `app/consumer.py`: consumer pool and lifecycle wiring. Gateway and lock deadlines are in `app/services/processing.py`. Prefetch is in `app/broker/handlers.py`.
- `tests/test_payments_db.py`, `tests/test_unit.py` and `tests/test_rabbit.py`: concurrency, failure and delivery checks. `tests/test_api_payments.py` covers replay and `tests/test_payment_concurrency_load.py` covers the two healthy orderings.

## Approval and supersession

The maintainer approved row locking, transaction boundaries, same-attempt redelivery, residual emulator replay and the rollout restriction on 2026-12-10. The maintainer subsequently approved the infrastructure header and budget, publication fallback and dedicated retry channel, invalid-message disposition, gateway timeout classification and healthy AC-4 envelope. The maintainer accepted M3 and authorized M4 on 2026-12-14. ADR-0002 and ADR-0003 remain in effect.
