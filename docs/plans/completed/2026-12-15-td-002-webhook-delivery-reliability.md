# TD-002. Webhook delivery reliability

- Task ID: TD-002
- Status: Completed
- Created / updated: 2026-12-15 / 2026-12-16
- Baseline: `master` at `2452b2e7726348181f54b440f5cdbca50aef80b2`
- Related issue / ADR / limitation: [TD-002](../../engineering/known-limitations.md), [ADR-0003](../../decisions/ADR-0003-webhook-outcome.md), [ADR-0004](../../decisions/ADR-0004-payment-concurrency.md), [ADR-0005](../../decisions/ADR-0005-durable-webhook-delivery.md), [completed TD-001 plan](../completed/2026-12-07-td-001-payment-concurrency.md)

## Objective and acceptance criteria

Make webhook work durable for new successful and business-declined payments. Preserve the committed payment outcome and resume eligible delivery work after interruption without depending on payment event redelivery. The approved behavior is recorded in ADR-0005. The worker performance targets are approved.

- [x] AC-1. For each eligible normal terminal outcome, commit one durable delivery record and the payment outcome together. In paired rollback tests neither terminal state nor delivery record survives. After a successful commit and interruption before the first POST, a fresh worker with no payment delivery available picks up the record on its next due poll. The receiver sees one call in this pre-send scenario. An independent session observes the original payment outcome and final webhook state. A final technical gateway failure creates zero delivery records under the proposed eligibility policy.
- [x] AC-2. Persist eligible retry scheduling and budget consumption across worker restarts. With default settings and observed outcomes 500, timeout, 200, verify three reserved attempts and the existing minimum delays of 1 and 2 seconds. With persistent failure or repeated lease loss, verify a finite terminal decision under the approved ambiguity policy and no further automatic sends after exhaustion. Verify committed and rolled-back outcomes of ambiguous database writes from independent sessions. Treat a timeout after receipt or a lost local result as uncertain and allow recovery duplicates within the approved budget.
- [x] AC-3. Two independent worker sessions competing for the same due record produce one owner during a healthy lease. An unrelated record can progress while HTTP for the first is blocked. No webhook transaction or payment row lock spans HTTP or backoff. Expired work becomes claimable and a superseded owner updates zero rows. Verify that late results cannot overwrite a committed terminal webhook state or change the payment outcome.
- [x] AC-4. Preserve webhook JSON fields, Decimal serialization, exact-byte HMAC-SHA256, headers, destination and public status values. Payment redelivery after terminal commit performs zero additional gateway calls and creates zero additional delivery records. Preserve normal success and decline notifications, technical-exhaustion payment disposition, HTTP idempotent replay, atomic payment creation/outbox, and TD-001 health-profile and concurrency checks. If approved, verify upgrade from the existing migration and a drain/rollback rehearsal on disposable resources, with an explicit legacy policy.

## Scope and non-goals

- In scope: crash-safe delivery intent and scheduling for newly finalized success and business decline, independent bounded webhook retries, delivery outcome reconciliation and an isolated worker lifecycle.
- Existing contracts to preserve: ADR-0004 payment row lock and attempt rules, payment retry/ACK/DLQ, terminal redelivery skip, payment/outbox creation, Decimal, webhook destination and wire contract. Reuse payment ID for receiver correlation. Preserve separate public payment and webhook status dimensions.
- Out of scope: recipient changes, exactly-once receiver effects, provider idempotency, manual redrive or bulk historical replay, technical-exhaustion notifications unless separately approved, payment outbox redesign, RabbitMQ topology, new dependencies, and remediation of TD-003 or TD-005 through TD-014. Keep current HTTP error classification. Worker ownership deadlines may need a narrowly scoped per-attempt bound for safe lease recovery. A general HTTP client timeout, response-size or transport policy redesign is outside scope.

## Current behavior and evidence

1. `app/services/processing.py` reads and validates the payment under the TD-001 row lock, runs the gateway, and commits the terminal outcome. The commit releases the payment lock. `expire_on_commit=False` in `app/db/session.py` allows the notifier to use the loaded payment outside that transaction. The normal terminal path then awaits `WebhookNotifier.send` inline in the consumer handler.
2. `app/services/webhook.py` builds `PaymentWebhookPayload`, serializes compact UTF-8 JSON, signs the exact bytes with HMAC-SHA256, and POSTs to the stored URL with `X-Payment-Id` and `X-Signature`. HTTPX `raise_for_status` determines success. All caught `HTTPError` outcomes use the same in-memory retry loop. Defaults are three total attempts, delays of 1 and 2 seconds, and a 5-second HTTPX timeout setting. This setting does not establish a single end-to-end attempt deadline.
3. Only after the loop returns does `PaymentProcessor` persist `webhook_status`, `webhook_attempts`, `webhook_error` and `webhook_delivered_at` in a separate commit. The webhook status enum is `pending`, `delivered`, `failed`. `pending` and zero attempts are initial defaults. The recorded values cannot establish whether a crashed process already sent a POST.
4. Terminal payment redelivery reads under lock and returns early for a valid event. The FastStream handler can acknowledge this normal return. A lost terminal commit response followed by reconciliation to terminal state also skips the inline webhook. Last `GatewayUnavailable` commits terminal FAILED and yields the payment DLQ disposition before the webhook branch. A business decline also uses FAILED and does send a webhook. The two statuses cannot be distinguished reliably by the public enum.
5. The existing payment outbox is written at payment creation, publishes payment events, and provides no durable webhook intent or recovery. A notifier or webhook persistence exception is caught and logged with rollback attempted. The consumer can then finish normally. Cancellation and process loss can leave the broker delivery open, but even a real redelivery cannot recover a terminal payment's webhook.
6. Existing tests cover exact signature bytes, retries ending in success, exhausted delivery with payment outcome preserved, and duplicate payment events. `test_unknown_commit_outcome_is_resolved_on_redelivery` explicitly expects a stranded PENDING webhook when the terminal commit happened before its reply was lost. These are baseline observations. Discovery did not rerun them.

### Failure windows

| Window | Baseline result | Proposed recovery |
|---|---|---|
| Before payment terminal commit or commit rolls back | Payment remains pending and TD-001 determines its next action. | Roll back the delivery record with the payment transaction. |
| Terminal commit succeeds, process stops before notifier or commit reply is lost | Payment terminal, webhook pending or zero attempts. Terminal replay skips. | Due record survives and a webhook worker can claim it independently. |
| Process stops during retry delay or before outcomes are persisted | Progress and retry counter exist only in memory. | Durable due time, attempt budget and claims survive restart. |
| Worker stops after claiming but before POST | There is no durable claim in the baseline. | Lease expiry enables recovery. A lost reservation may consume budget without a physical POST. |
| Receiver applies POST, but connection breaks, times out or returns an unreadable response | Receiver outcome unknown. Inline retry may duplicate the effect and may eventually record FAILED. | Preserve stable payment identity and recover within approved budget. FAILED means no confirmed success was durably recorded within the policy. Receiver deduplication remains necessary. |
| Receiver returns success, then process stops or result write fails | Receiver may have applied the event while local state stays PENDING. | Retry after lease expiry if budget remains. A newer owner fences stale writes. Duplicate POST remains possible. |
| Delivery outcome commit response is lost | Local code cannot tell whether the result persisted without rereading. | Reconcile from a fresh transaction. Committed DELIVERED remains final. An unresolved row follows lease and budget rules. |
| Worker database or receiver outage, crash after an outcome commit, or payment ACK loss | No independent durable webhook recovery exists. A terminal payment replay cannot recover a pending webhook. | Due work survives service loss. Terminal delivery state and unique intent prevent a payment replay from scheduling another record. An expired lease can allow overlap if an earlier HTTP call remains in flight. |

## Proposed approach and decisions

### Design alternatives

| Option | Guarantee and limitation | Cost |
|---|---|---|
| Resume PENDING webhook on terminal payment redelivery | Uses a broker retry opportunity, but a normal ACK, a missing redelivery or a DLQ disposition can still strand work. The PENDING flag proves neither eligibility nor whether POST occurred. | Small change with weak recovery and increased coupling to TD-001. |
| Scan payments for terminal and PENDING webhooks | Independent scanning can recover rows with explicit eligibility, due time, lease and budget. Current fields conflate legacy crash, attempted delivery and technical exhaustion. Additional fields put delivery ownership and scheduling on the payment table. | Migration, indexed scan and careful separation of payment and webhook writers. |
| Dedicated PostgreSQL delivery record and polling worker | Atomic intent with terminal payment write, restartable scheduling and fenced ownership. Supports healthy single ownership and permits duplicates around uncertain delivery or expired ownership. | One additive migration, a bounded worker and an operational lifecycle. No dependency on RabbitMQ for webhook work. |
| Broker-backed tasks published from a durable outbox | Can scale dispatch through broker queues. A direct post-commit publish reopens the gap. An outbox relay plus consumer still needs duplicate handling, outcome state and recovery policy. | Additional broker contracts/topology and publication failure handling. Defer for TD-002. |

### Approved design

[ADR-0005](../../decisions/ADR-0005-durable-webhook-delivery.md) records schema, state machine, transactions, configuration, migration, rollout, recovery and proposed M3 paths. A dedicated PostgreSQL record identifies eligibility. A short claim commits ownership and one reservation before HTTP, a guarded completion updates the job and projection, and a due expired final claim becomes FAILED without another POST. Public `webhook_attempts` is the durable reservation count for new jobs. Historical rows and technical exhaustion remain outside automatic recovery. Preserve the current webhook wire format, HMAC and classification of HTTP errors. Keep existing application rollback separate from destructive migration downgrade.

### Deterministic regression design

- M3 begins with a failing-before test on disposable PostgreSQL. Create an eligible payment, count gateway/HTTP calls, and inject confirmed server commit followed by a lost reply using the existing commit-fault test pattern. Verify from a fresh session that the payment is terminal before starting a fresh recovery entry point. Baseline redelivery leaves PENDING and receives zero POSTs. The new implementation completes an on-demand due poll without any payment redelivery. The acceptance assertion is a durable webhook outcome and exactly one POST in this pre-send fault case. Record assertion failure on baseline and pass after implementation, with the same behavioral assertion.
- Use `asyncio.Event` gates, independent sessions, controlled DB due/lease timestamps and bounded waits. Set leases or due timestamps relative to DB time in fixtures instead of arbitrary sleeps. Gate HTTP in `httpx.MockTransport` after recording the request, then inject cancellation, timeout or failing local result commit. Count physical requests and separately record persisted reservations. For unknown commit, test both a real commit followed by a synthetic lost response and the pre-commit rollback case. Verify terminal and pending state from a separate session before releasing the next gate.
- Cover one healthy owner, parallel progress for a second payment, expiry while the first owner is delayed, stale completion rejected, restart retaining retry schedule and pathological repeated expiry stopping at the approved budget. Assert unchanged payment amount, status, attempt and processed timestamp. Use actual PostgreSQL for locking, claims and atomicity. Use mock HTTP for deterministic sender-side faults. Use isolated RabbitMQ only for real disposition and TD-001 redelivery compatibility.
- Use a parameterized claim commit fault before and after the real commit. Verify that only a fresh confirmed live claim dispatches, and that reconciliation never grants a second POST under the same token. Exercise expiry of the final attempt explicitly. For no historical replay, seed legacy terminal rows with no job before the additive upgrade and confirm a worker poll sends nothing for those rows.
- Existing tests that currently expect inline webhook completion or a stranded post-commit webhook will need to target the approved worker boundary. Preserve their payment, callback count, payload and signature assertions. Keep actual test runner evidence and distinguish infrastructure failure from the intended RED.

## Approval record

| Decision / scope | Status | Evidence / date |
|---|---|---|
| Discovery, read-only review and this plan | Approved | Maintainer request, 2026-12-15 |
| Dedicated delivery table and worker, additive migration and fencing | Approved architecture | Maintainer M2 decisions, 2026-12-15 |
| New eligible outcomes and legacy handling | Approved | Success and business decline only, with no historical replay |
| Reservation budget, public attempt semantics and final ambiguity | Approved | Existing configurable budget defaults, durable reservations and FAILED on exhaustion |
| Poll, concurrency, deadline, lease and no heartbeat | Preliminary defaults approved | 1 s, 5 slots, 10 s and 30 s. Detailed implementation bounds recorded in ADR-0005 |
| Detailed implementation manifest, validation guardrails, load targets and M3 authorization | Approved | Maintainer authorization for M3 |

## Execution milestones

| ID | Task | Owner / allowed paths | Dependencies | Status |
|---|---|---|---|---|
| M1 | Discovery and plan | Main agent owns this plan. Independent architecture review is read-only. | None | Done |
| M2 | Record approved architecture, verification and independent review | Main agent owns plan and ADR. Reviewer is read-only. | M1 | Done |
| M3 | Record failing-before regression and implement | Approved paths and guardrails in ADR-0005 | M2 | Done |
| M4 | Targeted and full verification, independent review and documentation | Main agent integrates evidence and approved docs. Reviewer is read-only. | M3 | Done |

## Verification matrix

| Acceptance criterion | Command / evidence | Result | Details |
|---|---|---|---|
| AC-1 | PostgreSQL stranded webhook regression, terminal-commit faults and terminal replay | Passed | Baseline RED and worker GREEN. Confirmed terminal payment and job commit or roll back together. |
| AC-2 | PostgreSQL worker tests with injected HTTP and commit outcomes | Passed | Verified durable default retry delays, one POST per reservation, lost receiver response, cancellation, drain, ambiguous claim/outcome writes and final expiry. |
| AC-3 | Independent PostgreSQL sessions and two-process load | Passed | SKIP LOCKED claim, lease expiry, stale owner rejection, unrelated progress and no sender DB checkout. |
| AC-4 | Migration roundtrip, TD-001, API and webhook regressions, and repository `check-all` | Passed | Disposable resources. All nine tasks passed, including 124 unit and 97 integration tests. Formal acceptance remains at M4. |

### M4 acceptance evidence

The requirements above are unchanged. The artifact names below refer to the permanent TD-002 evidence bundle outside Git.

| Criterion | Tests and method | Actual result and evidence | Accepted limitation | Status |
|---|---|---|---|---|
| AC-1 | `test_stranded_webhook_recovers_after_terminal_commit`, `test_unknown_commit_outcome_is_resolved_on_redelivery[True/False]`, `test_consumer_is_idempotent`, `test_process_success`, `test_process_decline_is_not_retried` and technical exhaustion. Real PostgreSQL with independent sessions. Cancel after durable terminal commit before POST. Inject success-with-lost-reply and flushed rollback paths. | RED exited 1 on stranded PENDING, with one gateway call and no POST after terminal replay. GREEN used the separate due poll and retained one gateway call and a single POST ending in DELIVERED. The intent and outcome committed or rolled back together. Migration probe verified PK uniqueness. See `td002-baseline-red.log`, `td002-m4-green-migration-failure.log` and `td002-m4-check-all.log`. | Historical and technical-exhaustion rows remain ineligible. | Passed |
| AC-2 | `test_webhook_retries_then_delivers`, `test_webhook_failure_does_not_rollback_payment`, `test_webhook_worker_commit_uncertainty`, `test_webhook_inflight_recovery`, `test_expired_reservations_fence_stale_completion_and_recover_final_attempt`, `test_webhook_backoff_ceiling_and_overflow_protection`. Inject 500, receiver-side response loss, cancellation and before/after commit errors. Inspect real DB reservations and due times with fresh sessions. | Three reservations and one POST per slot in healthy dispatch, default delays 1 and 2 seconds, bounded restart and final unknown is FAILED with no further send. The committed and rolled-back claim and completion branches passed. See the M4 named test log and CLI smoke log. | A reservation can be spent before POST. Uncertain delivery can duplicate receiver effects across reservations. | Passed |
| AC-3 | `test_job_claim_skips_locked_rows_and_preserves_legacy_rows`, `test_expired_reservations_fence_stale_completion_and_recover_final_attempt`, `test_healthy_webhook_worker_load` and CLI smoke. Independent sessions, DB-clock controlled expiry and a controlled blocked HTTP request. | Competing claims and stale completion behaved as specified. The unrelated job delivered while HTTP was blocked. The expired final job finalized without a POST. The load test checked zero DB checkout by the HTTP task. See the named test, load and CLI smoke logs. | A stale token fences database writes. An external POST already in flight can still reach the receiver. | Passed |
| AC-4 | `test_webhook_migration_upgrade_and_disposable_downgrade_preserve_records`, `test_webhook_signature`, `test_replay_returns_current_status`, `test_amount_round_trip`, `test_outbox_rollback_leaves_no_payment`, TD-001 concurrency, real broker and both load cases. Verify Compose expansion and actual CLI against loopback HTTP. | Fresh schema, seeded upgrade, disposable downgrade and re-upgrade passed. Existing payments and outbox survived without job backfill. API, payload fields, exact HMAC bytes, destination and public status values were preserved. CLI delivered an eligible pending job after graceful stop and restart, keeping the prior unknown result terminal. See M4 gate, named tests, load and CLI smoke logs. | Application rollback retains jobs and projections. Destructive schema downgrade loses job history and requires separate production approval. | Passed |

The accepted M3 load run used two ready processes with five slots each, ten committed due jobs and a monotonic poll-release barrier. It observed all ten persisted DELIVERED in 0.510 seconds, five POSTs per process, one per payment and maximum HTTP time of 0.025 seconds. Duplicate jobs and pool exhaustion were zero. TD-001 confirm-to-gateway maxima were 3.708 and 3.485 seconds, with a connection reserve of five in each process. All 30 broker ACKs were observed before webhook release, followed by 11 single callbacks and persisted delivery outcomes. The original 15-second threshold, reserve and gateway concurrency assertions remain. These latency measurements cover only the healthy profile. See `td002-load-75247740ac29405cba32d7d12dad73ad.log`.

The M3 JSON hash matched recorded evidence. Since M3 did not record runtime input hashes, M4 repeated `uv run --locked python scripts/tasks.py check-all` and recorded file hashes. All nine tasks passed on disposable Testcontainers, 124 unit and 97 integration tests, zero skips, exit 0. The named database run passed 19 tests. The logging regression enables relevant loggers after Alembic and requires a safe outcome entry. The CLI smoke independently verifies that the synthetic URL marker reaches HTTP, its signature is valid, and the worker log omits the URL and marker.

## Risks and open questions

- Receiver effects can repeat after uncertain HTTP or outcome persistence, lease expiry or a process pause. A reserved slot can also be spent without a POST. Preserve these limits in the final documentation.
- The M3 paths, validation bounds and load targets are approved. Keep the TD-001 checks independent of webhook recovery. Production downgrade and deployment require separate approval.

## Progress and decision log

- 2026-12-15. Reconciled local `master` and `origin/master` tracking ref to the accepted post-merge TD-001 SHA. Read current contracts, TD-001 evidence and the TD-002 failure path. Static evidence confirms the recovery gap. Runtime reproduction is planned for the authorized implementation stage.
- 2026-12-15. Independent read-only architecture review confirmed the handoff gap, legacy eligibility ambiguity and failure boundaries. The task runner's `validate-ai` exited 0 with zero issues. `git diff --check` exited 0, and explicit checks passed for the new plan's relative links and whitespace. No tests or services were run.
- 2026-12-15. The maintainer approved M2 and the architecture, eligibility, durable accounting and preliminary worker defaults. Recorded the decision and proposed implementation envelope in ADR-0005. M3 remains gated on separate approval.
- 2026-12-15. Independent read-only M2 review found no architecture blocker. Incorporated bounded delay arithmetic including zero-base behavior, worker-only startup checks, explicit proposed database deadlines and separate worker completion in the TD-001 load harness. The reviewer made no edits and ran no tests.
- 2026-12-15. M2 documentation validation passed with zero `validate-ai` issues and successful diff, local link and whitespace checks. The unrelated untracked `stage6-5-integration.md` was present at intake and absent during final inspection. M2 did not modify or restore that path.
- 2026-12-16. Closed M2 with the approved Compose service, 365-day retry ceiling, worker database deadlines and isolated load profile. The 2-second lock and 3-second statement timeouts are local to the transaction. The 5-second database deadline starts after checkout and includes commit. A separate 5-second pool-slot wait applies before acquisition. Cancellation leaves any uncertain commit for fresh-state reconciliation. Documentation validation passed before the baseline regression.
- 2026-12-16. Baseline RED at `2452b2e7726348181f54b440f5cdbca50aef80b2`. Command `.venv/Scripts/python.exe -m pytest -p no:cacheprovider tests/test_payments_db.py -m integration -k stranded_webhook -q --tb=short` exited 1 in `test_stranded_webhook_recovers_after_terminal_commit`. An independent PostgreSQL session observed SUCCEEDED after the consumer committed. Cancellation before POST and terminal payment redelivery left webhook PENDING with one gateway call. The failed assertion was `stranded webhook was not recovered`. Log kept in system temporary storage as `td002-baseline-red.log`.
- 2026-12-16. GREEN retained the same recovery assertion and zero POSTs before the interruption. The new harness uses an independent worker poll in place of terminal payment replay as the recovery trigger. The separate idempotency test verifies terminal replay still skips the gateway and creates only one job. Targeted payment and RabbitMQ integration run passed 36 tests. Migration and claim verification passed three tests in disposable PostgreSQL, including upgrade from 0001, downgrade and re-upgrade while payment and outbox records survived.
- 2026-12-16. Targeted load suite passed three tests. TD-002 reached ten persisted DELIVERED outcomes in 0.510 seconds from the ready poll barrier. Each process sent five requests and max observed HTTP duration was 0.025 seconds. No duplicate job, pool exhaustion or DB checkout in the sending task was observed. TD-001 confirm-to-gateway maxima were 3.708 seconds and 3.485 seconds in duplicate-first and interleaved runs, with five free base connections per consumer. All 30 ACKs preceded release of the webhook gate, after which all 11 callbacks and stored outcomes were verified. The initial Windows test-harness shutdown hit IPC backpressure. Draining observations while joining fixed cleanup without changing any threshold.
- 2026-12-16. Independent code review identified HTTPX INFO logging of the callback URL and raised producer validation and deadline issues. Worker CLI suppresses HTTPX request logging, the consumer validates persisted retry policy before subscribing, and worker timeout validation rejects unrepresentable values. Added a URL redaction regression and documented shutdown grace and DB visibility. Application tests used disposable containers and controlled HTTP.
- 2026-12-16. The first final gate passed 124 unit tests and 96 integration tests, with one integration failure in the logging regression. Alembic's fixture logging configuration disabled the imported loggers, including legitimate worker logs. The test now explicitly enables the two relevant loggers and requires a sanitized outcome entry while excluding the URL marker.
- 2026-12-16. The repaired logging regression passed in isolation. The repeated `uv run --locked python scripts/tasks.py check-all` on baseline plus M3 working changes exited 0 with all nine tasks PASSED, 124 unit and 97 integration, zero skips. Integration used disposable PostgreSQL and RabbitMQ. Final JSON and log are outside Git in system temporary storage as `td002-m3-accepted-check-all.json` and `td002-m3-accepted-check-all.log`. Independent follow-up review found no blocking issue.
- 2026-12-16. The maintainer accepted M3 and authorized M4. Audited the approved master baseline, empty index and final scope. Repeated the full gate against a SHA-256 runtime input manifest and verified the same inputs after the run. A separate named PostgreSQL run passed 19 tests. The CLI smoke and explicit technical-exhaustion probe each passed. Both CLI processes exited zero after drain and restart with the delivery table retained. Read-only review found no blocking issue. The evidence bundle is at `D:/Code/async_payment_gate-verification-evidence/TD-002/M4-2026-12-16/`.

## Handoff

The M3 implementation manifest consists of:

- Payment and worker code: `app/services/processing.py`, `app/services/webhook.py`, `app/repositories/webhook_deliveries.py`, `app/webhook_worker.py`, `app/core/config.py`, `app/consumer.py`, `app/broker/handlers.py`.
- Schema and service definition: `app/db/models.py`, `alembic/versions/0002_webhook_deliveries.py`, `docker-compose.yml`.
- Tests: `tests/test_config.py`, `tests/test_payments_db.py`, `tests/test_rabbit.py`, `tests/test_payment_concurrency_load.py`, `tests/test_webhook_delivery_db.py`.
- Documentation: `README.md`, `docs/architecture/payment-lifecycle.md`, `docs/architecture/webhook-delivery.md`, `docs/operations/configuration.md`, ADR-0005 and this plan.

- Last completed milestone: M4, final local acceptance.
- Current working tree / relevant changes: This existing plan and new ADR-0005. The unrelated `stage6-5-integration.md` is outside scope.
- Next action: Obtain explicit publication authorization and verify hosted CI on the published revision.
- Pending approvals / blockers: No local acceptance blocker. Publication and deployment are separate authorizations.
- Checks to rerun: Reconcile the runtime inputs with the preserved checksum manifest before publication. Rerun applicable checks if inputs change.

## Closure

The approved local scope is resolved. AC-1 through AC-4 passed the local acceptance and review. The plan lifecycle permits archival after local acceptance. Hosted CI applies to publication and merge. Unknown HTTP outcomes, possible repeated receiver effects, and retained jobs during application rollback are documented in ADR-0005.
