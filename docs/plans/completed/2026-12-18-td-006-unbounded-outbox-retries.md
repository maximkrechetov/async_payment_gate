# Plan: TD-006 Unbounded Outbox Retries

- Task ID: TD-006
- Status: Completed
- Created / updated: 2026-12-19
- Baseline: master 26cf71ac5b899f1424848a159261c695342c97fc
- Related issue / ADR / limitation: [registry](../../engineering/known-limitations.md), [outbox](../../architecture/transactional-outbox.md), [messaging](../../architecture/messaging.md), [payment lifecycle](../../architecture/payment-lifecycle.md)

## Objective and acceptance criteria

Bound automatic work per event and redrive generation while preserving recoverability. [Accepted ADR-0009](../../decisions/ADR-0009-outbox-quarantine.md) specifies the implementation contract. M1 evidence below describes the baseline. Checked boxes record local M3 verification. M4 confirmed local acceptance. Publication remains pending.

- [x] AC-1 Bounded committed failures. Baseline emits call N+1. Under a consistent policy and committing failures, calls stop at N for a fresh row with a raising publisher, including N=1,20,100. No final delay or further automatic sends. Success leaves attempts unchanged.
- [x] AC-2 Durable quarantine. A fresh reader sees one retained row with exact IDs, payload, routing, logical attempt, count, reason, timestamp and uncertainty. Exhaustion causes zero payment changes or webhook jobs. Verify 202 replay and 409 conflict without extra events.
- [x] AC-3 Restart and concurrency. Reopening connections retains committed counts. Two sessions contending at N-1 produce one final charged failure and zero additional calls after quarantine.
- [x] AC-4 Legacy state. First successful selection of pending c>=N, including future rows, makes zero validation, publish and delay calls and parks the unchanged count. Lower and higher settings obey the state matrix. Published business fields remain unchanged.
- [x] AC-5 Explicit redrive. Exactly one audit receipt and reset per authorized generation, no CLI broker calls, unchanged identity and uncertainty, duplicate-safe request recovery and no writes on refusal or known rollback.
- [x] AC-6 Unknown outcomes. Demonstrate both durable commit branches, retained observed uncertainty, possible duplicate messages with stable identity and loss of uncommitted evidence. No inference of routed delivery from normal return.
- [x] AC-7 Visibility. Count and paged listing recover every parked row in a stable snapshot after restart. Commit-confirmed structured records contain only safe fields. No false confirmed transition on rollback. Document operator recovery and limitations.
- [x] AC-8 Isolation. A handled failure and a healthy adjacent event commit their respective outcomes in one batch. Other unlocked work proceeds during contention. No guarantee for a blocked batch.
- [x] AC-9 Migration. Fresh and populated PostgreSQL 18 upgrades preserve rows, old labels, constraint coverage, indexes and defaults. Forced migration failure rolls back. Downgrade refuses without data or revision changes.
- [x] AC-10 Compatibility. Existing payment, consumer, webhook, security and replay regressions and both load tests pass with original acceptance thresholds. No unrelated contract changes.

## Scope and non-goals

M3 implements the authorized manifest and tests on disposable databases and brokers. No production migration, deployment or AI infrastructure changes. No consumer, gateway, webhook, public API, event schema, topology, dependencies, Compose, reservation, timeout, circuit breaker or generic retry framework. TD-007 remains closed. TD-008, TD-009, TD-014 and D2 remain separate.

## Current behavior and evidence

The lifecycle and failure inventory in this section record the pre-change baseline. The accepted contract and M3/M4 results below describe the final relay.

### Baseline and prior acceptance

On 2026-12-18 master, origin/master and live refs/heads/master agreed. One worktree at D:/Code/async_payment_gate, clean tracked and untracked state and empty index before discovery. No sync needed. Merge PR #6 has parents 2e3e17426e4d1aba253fcfc2b974f38aa255ac9a and 23a65c40fc6ee5ed65ef029df7eaa7c1bc5138c2. GitHub check-runs for the baseline returned [Quality success](https://github.com/maximkrechetov/async_payment_gate/actions/runs/50058105860/job/154321507722) and [Integration success](https://github.com/maximkrechetov/async_payment_gate/actions/runs/50058105860/job/154321507182). These results supersede the local-only handoff for that revision. They do not cover this plan.

[TD-005](../completed/2026-12-17-td-005-retry-policy.md) is Completed, [ADR-0008](../../decisions/ADR-0008-consumer-failure-classification.md) Accepted and registry resolved in scope 2026-12-17. D2 remains open for pre-send serialization wrapped by the consumer retry publisher. External package D:/Code/async_payment_gate-verification-evidence/TD-005/TD005-M4-20261217-181234-91b337fd/ exists with acceptance.csv, gate3.json, selected.xml, ipv6.xml, supplement.xml, RED/GREEN logs and final manifest. Get-FileHash on manifest.txt matched the M4 SHA-256 652e163f156bb0a51a010393d9fb956c6365264bf8e307debee6e022d6fa4695. Availability and manifest fingerprint checked, no repeat of M4 or claim of every artifact revalidated.

### Registry and root cause

Line 12 gives TD-006 as “Medium: unbounded outbox retry” with evidence “`app/outbox_worker.py`: no attempt limit; assess poison rows and operational alerting”. Unresolved by context, no separate status field, threshold, exhaustion contract, test requirement or redrive policy. The plural task title is shorthand. The registry calls for investigation of poison rows and alerts. No maximum exists in settings, selection, model or transition logic. Every normally handled failure schedules another PENDING cycle. A capped interval bounds waiting only. Overflow, stalled I/O or a stopped worker can interrupt progress without providing exhaustion.

### Lifecycle on master

1. app/services/payments.py:28–68 adds and flushes payment, serializes PaymentCreatedEvent in JSON mode with payment ID, generated event UUID, UTC occurrence and logical attempt 1, adds payment.created and commits both. No broker dependency on creation. IntegrityError rolls back before replay lookup. Other failures require session rollback/close. See tests/test_payments_db.py:68–121.
2. app/db/models.py:174–207 stores separate row UUID, payment FK with cascade, routing key, JSONB, pending/published enum, integer attempts default zero, non-null availability default DB now, created time, nullable error and publication time. Partial pending index. No DB transition machine. app/repositories/outbox.py:15–23 selects pending due by PostgreSQL now(), oldest creation first without tie breaker, limited to 50 by default, FOR UPDATE SKIP LOCKED.
3. app/outbox_worker.py:19–42 opens one session and transaction per batch, materializes all rows and holds their locks through sequential validation, broker awaits and transaction end. No relay deadline on publish or batch. Another session skips locked rows while locks survive. A blocked send can stall all selected rows. Losing the DB session can release locks independently of an in-flight publish.
4. app/schemas/events.py:9–14 validates payload as PaymentCreatedEvent regardless of event_type. Missing event_id or occurred_at generates a fresh value. Complete persisted events preserve both. app/broker/topology.py:5–31 defines durable direct payments with normal key payments.new. Relay uses stored key, persist=True and str(row.id) as AMQP message_id. Consumer retry uses event_id separately. Neither provides deduplication.
5. app/broker/core.py:5 uses the default RabbitBroker. Static locked path in FastStream 0.7.8 rabbit/broker/broker.py:320–322,387–414 and publisher/producer.py:229 forwards mandatory=True and timeout=None. schemas/channel.py:21–27 and helpers/channel_manager.py:74–75 enable confirms with on_return_raises=False. aio-pika 10.2.3 exchange.py:247–259 and aiormq 7.2.5 channel.py:513–573 distinguish ACK, DeliveryError for negative confirmation and a correlated return resolved as a message. The relay ignores the result. Any normal return sets PUBLISHED, UTC published_at and clears last_error, retaining prior attempts and availability. No proof of consumption or routing. The dedicated confirmed retry channel in app/broker/publisher.py:35–75 has different return handling.
6. Ordinary Exception from validation or publication enters the same handler. app/core/retry.py:1–3 computes min(base * float(2 ** max(k - 1, 0)), cap) for k = attempts + 1. Then increment, store first 2000 characters of type and error, set available_at to application UTC now plus delay and warn with ID and delay. PENDING persists. app/core/config.py:62–68 defaults OUTBOX_BASE_DELAY=1 second, MAX_DELAY=60, BATCH_SIZE=50, POLL_INTERVAL=1 second under OUTBOX_ prefix. No total time window. Clock skew can shift eligibility.
7. Only successful transaction exit makes changes durable. attempts counts committed handled failures including pre-send errors. Success does not increment. A later exception outside the handler can roll back all earlier changes while broker effects remain. Return value counts selected rows, including failures. run at lines 45–57 sleeps only for empty batches or caught batch errors. Startup topology and broker entry precede run at lines 60–76. Startup failure can exit before polling. Restart reads committed state, with no automatic reconciliation of prior sends.
8. README.md:179,234–236 and [troubleshooting](../../operations/troubleshooting.md) offer status counts, logs and manual inspection of attempts, availability and last_error. No dedicated exhaustion alert, quarantine, explicit redrive or admission ledger found. Raw errors can contain input data. Avoid copying them. Persistent failures consume repeated selections, locks, writes and warnings, plus broker work when sends are reached. Rates unmeasured. Handled failures allow neighbors through. Stalls, rollback and recurrent oldest rows can impede them.

### Failure matrix

W = relay lines 19–42, R = run/startup lines 45–76, Q = repository query, V = event schema, B = locked broker path above, D = transaction semantics, X = delay helper. C means source-confirmed branch, I means inferred consequence under the given injection, U means outcome unavailable without external evidence. No live fault injection claimed.

F = if batch commits, pending +1 and deferred retry. S = if committed, published +0 and no retry. Z = no durable change or increment, eligible on next due poll after recovery. All F/S updates are provisional until the single commit. For every row, stored identifiers remain untouched and any send uses the same row message ID and complete event identity, subject to V defaults. Duplicate column concerns this incident, earlier possible admissions carry forward independently. Loss means missing business delivery, including a false success. Retained pending rows can stall indefinitely.

| Origin and evidence | Current handling and transaction | Possible send / duplicate / loss | TD-006 relevance |
|---|---|---|---|
| Broker down before startup R C | topology or enter fails, no batch Z, restart required | none / no / stalled | no budget spent |
| Broker unavailable before send W C | raised inside publish F | none if proven / no / delayed | repeated F |
| Connection failure W B I | before write F, after write F if raised, waiting may hold TX | possible / yes / stalled if hung | preserve phase |
| Channel closes B W I | raised F or wait for recovery | possible / yes / stalled | uncertain admission |
| Publication timeout W B I | no configured deadline, ordinary timeout F, cancellation below | possible / yes / stalled | no wall-clock bound |
| Negative confirm B W C | DeliveryError F | transmitted, no positive admission / possible on partial effects / delayed | charge F |
| Lost confirmation W B U | raised F or unresolved await | unknown / yes / stalled | flag uncertainty |
| Unroutable return B W I | normal returned message S, exception F | sent / possible on retry / yes if S unrouted | TD-008 bypass |
| Invalid payload V W C | validation failure F before send | none / no / blocked until repair | poison row |
| Unsupported event_type W V C | ignored, valid shape follows S or F, invalid F | possible / possible / wrong semantics | no type guard |
| Serialization W I | proven encoder error before send F | none / no / blocked until repair | include pre-send |
| Programming error W X I | inside try F, in handler or success update abort Z | depends on phase / possible / batch stall | origin matters |
| DB connection loss Q D I | before select Z, mid-batch abort Z unless commit uncertain | possible mid-batch / yes / stalled | lost locks and counts |
| DB statement or flush failure D I | whole batch rolls back Z | previous sends possible / yes / delayed | no committed charge |
| Successful send then confirmed commit failure W D I | rollback Z, retry original row | yes / yes / no deletion | repeated sends outside cap |
| Unknown commit reply D U | F, S or Z by actual commit, worker logs error then polls DB | possible / yes if retried / S subject to TD-008 | fresh read required |
| Cancellation W R I | CancelledError escapes, rollback before commit, commit race U | possible / yes / stalled until resumed | no reliable charge |
| Worker crash D R I | uncommitted Z after disconnect, committed F/S survive | possible / yes / stalled until restart | restart boundary |
| Repeated failure W X C | repeated F, then overflow can abort Z | depends on phase / possible / starvation | core defect plus TD-009 |
| Concurrent relays Q D I | second skips live lock, independent TX, later retry after release | possible after rollback or lock loss / yes / no deletion | serialize transition |

## Proposed approach and decisions

### Alternatives for M2

All retain at-least-once duplicate risk, the independent routing gap and payment state unless stated. Complexity includes operation. None resolves DB/broker atomicity.

| Option | Code, schema, rollout and rollback | Outage, recovery and payment | Uncertainty, concurrency, diagnostics and proof |
|---|---|---|---|
| A Unlimited | low, unchanged, no migration | automatic recovery after outage subject to overflow, poison blocks payment | locks unchanged, ambiguous resends, warnings only, finite repeat control fails AC-1 |
| B Terminal failed row | medium, enum and CHECK migration, drain incompatible workers, retain schema on rollback | mass terminal failures on long outage, pending payments effectively stranded without procedure | lock transition, ambiguous duplicates before stop, count failed rows, test terminal exclusion |
| C Durable quarantine | medium, same row plus reason, time and uncertainty, additive migration and compatible readers | outage creates backlog, inspect preserved events, no automatic recovery after cap | locked transition, alert age/count, test restart and ambiguity, loss of progress without redrive |
| D Bound plus operator redrive | medium-high, C plus audit and guarded command, disable command first on rollback | staged recovery after restoration, pending until delivered, operator availability required | fence concurrent actions, ambiguous replay may duplicate, audit and race tests |
| E Cooldown or breaker | medium local or high shared, shared coordination may need migration, reversible flag | reduces outage load, resumes automatically but poison retries indefinitely, delays healthy payments | per-worker disagreement, admission still uncertain, track open time and test clock races |
| F Origin-aware policy | high, persist classification and policy, version migration and reader compatibility | early quarantine for proven deterministic errors, infrastructure may retry forever unless also bounded, wrong classification strands payment | retain unknown across workers, duplicate risk on fallback, per-origin metrics and phase-injection suite |

### Accepted M2 contract implemented in M3

The [accepted ADR](../../decisions/ADR-0009-outbox-quarantine.md) specifies all fields, transitions, transaction and operational rules. It supersedes the M1 alternatives.

- Select pending AND (attempts >= N OR available_at <= DB now) in ordinary bounded polls, oldest created then UUID, FOR UPDATE SKIP LOCKED. Use one session and one transaction per sequential batch as today. Precheck under lock before validation, send or arithmetic. Future exhausted rows qualify immediately. No hardcoded migration budget, startup sweep, reservation, lease or out-of-band publication.
- c counts committed unsuccessful cycles of this generation. c>=N parks without increment. Otherwise failure k=c+1 below N reschedules, k=N increments and parks atomically without delay. Normal return publishes without increment. Aborts revert all provisional changes. New sessions respect committed state. No physical send ceiling across rollback, crash or uncertain commit. Never infer outcome solely from exception class.
- OUTBOX_MAX_FAILURES integer 20 in 1–100. Existing defaults for base, cap, batch and poll stay 1 s, 60 s, 50 and 1 s. Seconds finite in [0.000001,31536000], batch integer in [1,2147483647]. The largest scheduled exponent is 98. Nominal default delay sum 843 seconds. Existing numeric acceptance tightens. Reject the conflicting OUTBOX JSON source. Preflight shared settings, dotenv and actual process environment, including Compose interpolation. No automatic policy reload.
- Only QUARANTINED can be redriven. Listing and count read PostgreSQL. python -m scripts.outbox_admin redrive requires outbox UUID, expected generation, request UUID, allowlisted reason and explicit duplicate acknowledgement. Trust existing administrative shell/DB access only. Reconcile ambiguous histories manually. Lock parent payment then outbox. Validate original identity, generation, durable state, payment eligibility and authorization prerequisites. In one transaction insert the append-only generation snapshot and reset c=0, g=g+1, due now. Never publish from CLI. Preserve history, payload, IDs, key, logical attempt and sticky uncertainty. Retry a lost receipt only with identical request parameters.
- Unknown publish outcomes spend a failure on commit. Preserve publication_uncertain through later errors, success and redrive. Legacy starts true. False cannot exclude earlier uncommitted sends. After unknown DB commit discard session and use fresh locked polling or receipt lookup. Emit only post-commit quarantine confirmations. Inventory, recovery and alerts rely on operator checks. No guaranteed notification.
- TD-008 remains a separate possible false PUBLISHED on normal return. No routing guarantee or confirmation change. TD-009 remains separate, protected here by both guards and validated input domain. Neither blocks the defined ACs. Lack of a publication deadline is the TD-015 follow-up. Waiting inside publish_batch holds selected locks, prevents commit and can delay shutdown indefinitely. Stop signals only set the loop flag. Limits bind committed cycles only.

### Migration, rollout and rollback

Use one additive transactional revision 0004_outbox_quarantine after confirmed head 0003_webhook_destination_policy. The ADR defines nullability, constraints, labels and audit fields. Under the existing advisory lock verify and replace the old two-label CHECK using frozen name ck_outbox_ck_outbox_outbox_status. Use only text comparisons against status::text before commit. No DML using the new enum label. Preserve pending index, defaults, FK and existing fields. Add quarantine time, safe reason, generation, sticky uncertainty and independent outbox_redrives receipts keyed by request UUID with unique row/generation. Retain all history. Roll back failed DDL transaction or inspect actual catalogs after uncertain commit. Never infer revision state from the exit exception.

Drain and stop all old relays and incompatible readers. Verify common environment and preflight, migrate, verify catalogs and CLI, start a single compatible relay then scale identical instances. Check pending high counts including future rows and parked inventory. Lower limits classify existing rows. Higher limits cannot re-enable quarantine. During rollback stop writes, preserve schema, inventory and audit, repair forward and resume only compatible software. Refuse downgrade before any DDL. Real deployment recovery remains outside M3. No release authority.

### Compatibility requirements

- [TD-001](../completed/2026-12-07-td-001-payment-concurrency.md) and ADR-0004 retain serialized payment access, logical numbering, separate infrastructure recovery, confirmed handoff, ambiguous commit reconciliation and healthy consumer load limits.
- [TD-002](../completed/2026-12-15-td-002-webhook-delivery-reliability.md) and ADR-0005 retain atomic eligible terminal outcome and durable job, reservation, fencing, lease recovery, bounded attempts, signature bytes and healthy worker thresholds.
- [TD-003](../completed/2026-12-16-td-003-webhook-ssrf.md) and ADR-0006 retain connection enforcement, DNS classification, TLS validation, proxy and redirect restrictions and terminal policy rejection.
- [TD-004](../completed/2026-12-17-td-004-idempotency.md) and ADR-0007 preserve authenticated API, five-field equivalence including JSONB, current-status 202 replay and 409 without replay header or writes.
- TD-005 and ADR-0008 retain origin-aware handling, bounded ArgumentError recovery and unknown fallback, commit reconciliation, double cleanup failure and SkipMessage unsettled until channel closure. Keep D2 separate. Older root and scoped warnings about unprotected processing, inline webhooks and blanket consumer retry are historical relative to accepted decisions and current code. No instruction changes.

### Exact implementation manifest

E = existing, N = new. Four N paths were added during M3. Review roles A architect, D database engineer, M messaging engineer, T test engineer, S security reviewer, C code reviewer and W documentation writer. All 22 entries are in scope for M3. Main agent owns plan integration.

| File | Change and constraint | AC | Review |
|---|---|---|---|
| E app/core/config.py | Typed settings, source conflict and bounds. Preserve defaults and unrelated retry settings | 1,4,10 | A,T |
| E .env.example | Document the new prefixed value and effective container caveat. No credentials | 1,7 | W |
| E app/db/models.py | QUARANTINED, metadata, checks, audit model and uniqueness. Match PostgreSQL labels and defaults | 2,5,9 | D |
| N alembic/versions/0004_outbox_quarantine.py | Single transactional expansion and explicit downgrade refusal. Preserve advisory lock, old data and index | 4,5,9 | D,A |
| E app/repositories/outbox.py | Locked OR selection, safe inventory, receipt lookup and atomic guarded mutation in caller-owned transaction. No broker or shared session | 3,4,5,7,8 | D,A |
| E app/outbox_worker.py | Prechecks, identity validation, transitions, safe failure codes and post-commit diagnostics. Preserve broker settings and batch lifetime | 1–4,6–8 | M,D,C |
| N scripts/outbox_admin.py | Typed CLI arguments, safe JSON, session lifecycle, receipt reconciliation and exit codes. Single-event DB operation only | 5–7 | D,S |
| E tests/test_config.py | Defaults, env conflicts, types and bounds. Preserve existing config tests | 1,4,10 | T |
| E tests/test_unit.py | Backoff guards and phase-specific failure doubles. No new framework | 1,2,6 | T,M |
| N tests/test_outbox_db.py | Baseline RED first, PostgreSQL state, restart, race, CLI audit and visibility cases using existing factories | 1–8 | T,D |
| E tests/test_rabbit.py | Actual accepted-send ambiguity and DB commit branches. No missing-binding fix or topology mutation | 5,6,8 | T,M |
| N tests/test_outbox_migration.py | Independent fresh and populated upgrades, historical webhook controls, atomic failure, refusal and catalog assertions | 4,9,10 | T,D |
| E tests/test_webhook_delivery_db.py | Pin only the two historical upgrade targets at lines 306 and 312 to 0003_webhook_destination_policy. Preserve all downgrade and data assertions | 9,10 | T,D |
| E README.md | Quick recovery commands and delivery limitations. Preserve API contracts | 6,7 | W |
| E docs/architecture/transactional-outbox.md | Count, transitions and duplicate windows. Preserve atomic creation | 1–6 | A,M |
| E docs/operations/configuration.md | Settings table, arithmetic limits and coordinated restart | 1,4 | W |
| E docs/operations/troubleshooting.md | Inventory, restricted redrive, reconciliation, shutdown and rollback procedure | 5–9 | S,D,W |
| E docs/development/testing.md | Test map and isolated gates | 1–10 | T |
| E docs/decisions/README.md | Register ADR after authorization | 1–10 | W |
| E docs/decisions/ADR-0009-outbox-quarantine.md | Record final decision only upon approval | 1–10 | A |
| E docs/plans/completed/2026-12-18-td-006-unbounded-outbox-retries.md | Local acceptance, approvals and publication handoff | 1–10 | A |
| E docs/engineering/known-limitations.md | Add TD-015 in M3 and record scoped TD-006 resolution in M4. Keep TD-008, TD-009, TD-014 and D2 independent | 1–10 | A,W |

No new service layer. Reuse typed repository and existing session infrastructure. Keep local event validation identical across worker and administrative operation using a small shared helper in app/repositories/outbox.py if needed. No shared fixture edits planned. Historical webhook migration tests otherwise cross the new downgrade refusal. Pinning preserves their real target while the separate new migration suite must assert webhook rows survive the expanded head.

## Approval record

| Decision / scope | Status | Evidence / date |
|---|---|---|
| M1 discovery and its results | Approved | User acceptance 2026-12-18 |
| M2 architecture and plan update | Approved | User request 2026-12-18, two documents only |
| Committed failures, batch locks, quarantine, explicit audited redrive, operational visibility and independent debt | Approved | Maintainer design direction 2026-12-18 |
| ADR-0009 exact details, settings, migration, command and manifest | Approved | M3 authorization on 2026-12-18 |
| M3 regression and implementation | Approved | 2026-12-18, disposable resources only |
| M4 local verification and closure | Approved | M3 accepted and M4 authorized on 2026-12-19 |
| Publication | Pending | Separate explicit approval required |

## Execution milestones

| ID | Task | Owner / allowed paths | Dependencies | Status |
|---|---|---|---|---|
| M1 | Discovery and finite evidence | Main agent, this plan | Accepted baseline | Completed |
| M2 | Architecture contract, independent review and validation | Main agent, this plan and Proposed ADR only | M1 acceptance | Completed |
| M3 | Baseline RED, scoped implementation, GREEN and verification | Approved manifest only | Accepted ADR and explicit M3 approval | Completed |
| M4 | Independent review, acceptance, documentation closure and PR preparation | Main agent and read-only reviewers | Verified implementation | Completed |

## Verification matrix

| Acceptance criterion | Command / evidence | Result | Details |
|---|---|---|---|
| M1 baseline | git status -sb, git diff --cached --stat, git worktree list, git rev-parse master origin/master, git show -s HEAD | Passed | exit 0 with per-command safe.directory override after sandbox ownership refusal |
| M1 hosted | git ls-remote origin refs/heads/master and Invoke-RestMethod GitHub commits/{baseline}/check-runs | Passed | sandbox network failed, authorized host command exit 0, results above |
| M1 AC-1 characterization | finite probe below | Passed | exit 0, actual relay with doubles, no DB or AMQP proof |
| M1 documentation | validate-ai, links, paths, whitespace and status below | Passed | exit 0 each, zero structural issues, 13 local links and 26 repository paths verified, only this untracked plan |
| M2 architecture | Alembic head, offline DDL, settings and arithmetic probes | Passed | exit 0, static and bounded evidence below |
| M2 documentation | validate-ai, links, paths, whitespace, Git checks | Passed | exit 0, zero structural issues, 17 local links, 32 current paths, four proposed files, two untracked documents |
| AC-1 | red.log, green.log, test_committed_failure_limit | Passed | 2/21/101 calls before, 1/20/100 after, no automatic recovery once parked |
| AC-2 | read_row, test_restart_budget_and_replay, identity cases | Passed | event retained, zero payment attempts and jobs, 202/409 |
| AC-3 | test_relay_contention, test_restart_budget_and_replay | Passed | new sessions, locks, independent neighbor, rollback and cancellation |
| AC-4 | test_exhausted_legacy, test_configuration_change_and_success | Passed | due and future, 20 through int maximum, changed limits |
| AC-5 | test_redrive_contention, test_cross_row_request_collision, test_inventory_and_generations | Passed | no double reset, two generations retained, same receipt after deletion |
| AC-6 | test_relay_uncertain_send_redrive, test_relay_send_commit_window, test_commit_boundary, test_unavailable_receipt_after_commit | Passed | real duplicate observations, two DB commit branches, unknown receipt exit 3 and identical retry |
| AC-7 | test_inventory_and_generations, test_commit_boundary | Passed | safe post-commit logs, CLI JSON, pagination, restart and rollback controls |
| AC-8 | test_committed_failure_limit, test_relay_contention | Passed | healthy same-batch neighbor and independent workers under bounded injection |
| AC-9 | tests/test_outbox_migration.py and pinned historical webhook path | Passed | PostgreSQL 18.6 fresh, populated, rollback, refusal, schema and receipt retention |
| AC-10 | gate.json and gate.log | Passed | 260 unit and 165 integration, zero skips. Both consumer orderings and healthy webhook load passed unchanged |

### Reproducible discovery

PowerShell, project .venv Python 3.13.18. External temporary evidence in C:/Users/User/AppData/Local/Temp/td006-m1-20261218. Run from repository root with the same temporary directory while available.

```powershell
$ev = Join-Path $env:TEMP 'td006-m1-20261218'
$env:UV_CACHE_DIR = Join-Path $ev 'uv'
Get-Content -Raw "$ev/probe.py" | uv run --offline --locked python -B - | Tee-Object "$ev/probe.log"
uv run --offline --locked python scripts/tasks.py validate-ai --json-report "$ev/validate-ai.json"
Get-Content -Raw "$ev/docs.py" | uv run --offline --locked python -B -
git -c safe.directory=D:/Code/async_payment_gate diff --check
git -c safe.directory=D:/Code/async_payment_gate diff --cached --check
git -c safe.directory=D:/Code/async_payment_gate status --short --untracked-files=all
```

Probe compiled the actual PostgreSQL selection (pending and due, LIMIT 50 FOR UPDATE SKIP LOCKED). Fake session mirrored eligibility in memory, no transaction engine. Two complete synthetic identities, frozen UTC advanced to each due time, one broker double raises ConnectionError, other returns normally. Each publish_batch bounded at two seconds. First batch returned 2, next eleven returned 1. Healthy row published, failing row pending through 12, no published_at, one unique (message ID, event ID, logical attempt) across 12 calls. Delays 1, 2, 4, 8, 16, 32 then six times 60 seconds. Separate seed 1024 raised OverflowError with attempts unchanged. The finite sample demonstrates repeat behavior. Absence of a policy boundary follows from source. No Docker required or used. No restart, rollback, throughput or live broker claim.

Documentation check uses an external Python script to resolve local Markdown file links, check named paths and inspect untracked plan bytes directly for trailing whitespace and final newline. External URLs are outside the local link check. Git diff alone omits untracked content.

### M3 deterministic RED and GREEN design

Resources and assertions apply to each row unless overridden. U = pure unit with synthetic settings or broker/session doubles, two seconds per case. P = disposable real PostgreSQL 18 via session_factory with deterministic publisher double, 30 seconds per case, 90 for N=100. B = P plus real isolated RabbitMQ via rabbit and channel with real topology and no competing consumer, 30 seconds per case and eight seconds per expected message. M = separate disposable PostgreSQL 18 database and Alembic, 120 seconds per case after startup. Bound each barrier wait at five seconds, release in finally and join or cancel tasks. Use asyncio.timeout for asynchronous cases and a parent process deadline for synchronous migration or CLI tests. Preflight Docker server, doctor and effective disposable DSN before integration. No shared truncation, broker purge or unbounded retry loop.

Default fixture F = PaymentService creation, pending payment/0, no job, one complete pending event due now, c=0, generation g=0, no uncertainty under new schema. Snapshot every original field. Q = F after N committed broker failures with observed ambiguity. For every relay and CLI case assert row cardinality, exact stored payload, payment link, routing, event ID, occurrence, attempt and AMQP row message ID on each call. Check payment and job counts, c, g, status, availability, error, uncertainty, audit and timestamps from fresh sessions after transaction end. No writes or calls unless specified. For U assert equivalent in-memory effects only. CLI and migration cases require zero publisher calls. Compare message multiplicity separately from callback count. No sleeps for interleaving.

Only the first case is the required baseline RED. Run it before implementation against the accepted SHA with a test-local N and existing fields only. Replace the worker's settings.outbox with an isolated OutboxSettings(_env_file=None, max_failures=N) instance. Baseline ignores the extra field. Clear OUTBOX and prefixed sources first. Other rows state baseline characterization or unavailable new behavior. Missing attributes or enum imports do not count as RED.

| Case / resource / initial state | Injection and synchronization | Baseline expectation | Corrected assertions |
|---|---|---|---|
| AC-1 P F, N=1,20,100 | Raise on every broker call. For each of N cycles commit, record c and delay, advance only pending available_at to due in separate transaction, then poll once more | N+1 calls, c=N+1 pending. RED assertion on calls first | N calls, c=N quarantined, N-1 delays, last poll selects zero. Repeat after restoring publisher, still zero |
| AC-1 U settings | Isolate env and dotenv. Omit fields then set prefixed strings, bad types, 0, negatives, 101, nonfinite and range edges. Sweep k=1..99 at min/max and cap<base | Missing limit, unsafe delay inputs accepted | Exact ADR defaults and validation, finite rounded deadlines, no helper call after exhaustion |
| AC-1/2 P F c=N-1 | Return normally on next call, poll again | Same success control | One call, PUBLISHED, c=N-1, cleared error, published_at set, no quarantine |
| AC-2 U/P F N=1 | Omit event_id or occurred_at, mismatch payment, pass true, 1.0 or a string for attempt, or force validation error, then separately raise same exception type inside publish. Trap delay calls. Exercise equivalent and conflicting API requests | Missing fields can regenerate, failures remain pending | Invalid event zero sends, broker case one call, c=1 parked with distinct safe phase evidence, 202/409 and one row |
| AC-3 P F N=2 | Fail once, dispose isolated engine, reopen with new factory, advance due, fail then restart again | Third call possible | c=1 persists, second failure parks, total two calls, no third |
| AC-3/8 P F c=N-1 plus newer neighbor | Batch size one. A waits inside publish holding first lock. B polls and completes neighbor, release A to fail, poll B again | A deferred pending | One call each, B skips A then sees no eligible A, neighbor published c=0, A parked c=N |
| AC-4 P seeded rows | Set N=20. Seed c=20,21,1024,1025,2147483647 due and future, published control and future c=19. Trap validation, publish and delay | Due poison rows reach publisher, future exhausted ignored | All exhausted pending park with original c and limit_reached, no calls, published and under-limit future unchanged |
| AC-4 P F c=19 | Drain workers, lower 20 to 19 while future, poll. Raise to 100 and poll. Separate pending control c=20 due under 100 | No limit distinction | Parked c=19 remains parked with zero calls. Control one failure c=21 pending |
| AC-5 P Q | Trusted command with exact generation, reason and token. Retry same command then different token. Repeat through second exhaustion and redrive. Replay stale token | No CLI | One receipt per generation, g=1 then 2, c=0 due after each reset. Old token returns original receipt only. New stale request refused. First history intact |
| AC-5 P Q | Pause A after flush. Observe B blocked on parent via pg_blocking_pids, poll relay, release A and poll after commit. Repeat distinct and identical tokens. For two rows race one token at audit insert | No CLI | One reset and one audit, other refused or same receipt. No send before commit. One normal relay success afterward, c=0 g=1. Cross-row token loser rolls back unchanged |
| AC-5 P Q | Inject error after audit flush before commit. Separately lose reply after real commit. Retry same token after fresh read | No CLI | Rollback leaves Q and zero audit. Lost reply leaves one receipt and pending g=1 c=0. No second reset |
| AC-5 P mixed | Missing ID, pending, published, stale, terminal or progressed payment, missing acknowledgement, wrong reason, mismatched identity, routing, token collision and broken payload | No CLI | Nonzero refusal, unchanged snapshot and audit. Ambiguous case allowed only after explicit reconciliation |
| AC-6 P F N=2 | Raise inside publish then inject local validation failure next due cycle. Redrive with acknowledgement and manual_reconciliation | Last error overwrites history | One call, c=2 parked, unknown evidence survives later pre-send failure, receipt and g=1 reset |
| AC-6 P F c=N-1 | Raise then intercept batch commit before real commit or after successful commit. Reopen session for next poll | No quarantine | One initial call. Aborted c=N-1 has no new evidence and permits another call. Committed c=N parked, no repeat. Neither emits confirmed log on unknown reply |
| AC-6 P F | Use events to cancel before broker call at selection and inside publisher await before return | Cancellation escapes | Zero then one entered call in separate cases, prove selected lock held via SKIP LOCKED before cancellation, no committed update, locks released, fresh poll possible |
| AC-6 B F N=1 | Delegate real publish then raise after normal return. Observe original queue delivery, acknowledge test message, redrive and let real relay publish | First error retained pending | One real delivery while parked with c=1 unknown. Second matching delivery after redrive, PUBLISHED g=1 c=0, uncertainty retained |
| AC-6 B F | Observe real send then force known rollback before commit. Separate run loses response after successful DB commit. Read DB before polling again | Duplicate window already present | Rollback pending c=0 then duplicate on retry. Committed PUBLISHED c=0 suppresses repeat. Verify two versus one matching deliveries and queue empty after drain |
| AC-7 P multiple Q | Capture logs and CLI output with sentinel secret in exception. Restart, list pages of one with equal timestamps, count, redrive one. Repeat with aborted batch | No inventory interface | Matching UUID sets and count minus one after reset. One safe confirmation per observed commit, zero for rollback. No sentinel or raw payload |
| AC-8 P F plus neighbor | First call raises on failure N, next succeeds in same batch. Separate blocked-await control with explicit release | Both processed on handled failure, pending first | One call each, first parked, second published. While blocked no batch commit or progress claim |
| AC-9 M empty and populated 0003 | Run fresh head separately. Seed pending, future, high counters, published, claimed and policy_rejected webhook rows. Upgrade with actual advisory lock. Compare catalogs and rows, attempt invalid shapes | Two labels, no quarantine | Three labels and matching CHECK, defaults, indexes and FK. Legacy uncertainty true, fresh false. No runtime N in migration. Quarantine works after commit |
| AC-9 M populated | Inject exception after transactional DDL before stamp. Retry upgrade after verified rollback. Seed Q and history then request downgrade | No new revision | Failure leaves 0003 intact. Upgrade succeeds. Downgrade refuses with 0004 and all row snapshots unchanged |
| AC-10 P/B and existing suites | Existing fixtures, unchanged deadlines, original healthy load assertions and CI gates | Accepted master controls | No regressions in listed prior guarantees or thresholds |

Explicitly bind a real RabbitBroker(rabbit) to the imported relay broker as in tests/test_rabbit.py:768–773. For CLI tests inject a factory or set verified disposable pg_dsn fields in an isolated subprocess without dotenv. tests/conftest.py:169–190 clears POSTGRES_ but leaves top-level OUTBOX. Never rely on ambient settings. For cancellation while publishing, hold the await on an event, assert a second session cannot lock the selected row with SKIP LOCKED, signal stop and verify the batch remains suspended until cancellation. Use SQL and broker spies for counts, never infer them from publish_batch return. B cases require actual queue observations and preserve TD-008 as a separate missing-binding investigation. Use dedicated factory injection for CLI tests because existing fixture patches relay and session module only. Isolate audit data with unique IDs or a dedicated per-test database since its independent history survives payment truncation. For M use an independent disposable container because pg_dsn already upgrades to head. Run synchronous Alembic outside a running event loop. Ensure no real credentials appear in logs.

### M2 evidence and future gates

On 2026-12-18 git status -sb and git rev-parse HEAD origin/master with the M1 per-command safe.directory override and authorized git ls-remote origin refs/heads/master returned exit 0. All matched the accepted SHA. The M1 plan was the only preexisting untracked file. The decision registry and directory ended at ADR-0008.

External temporary diagnostics, no DB, container, migration execution or broker. Commands from root, exit 0.

```powershell
$ev = Join-Path $env:TEMP 'td006-m2-20261218'
$env:UV_CACHE_DIR = Join-Path $ev 'uv'
uv run --offline --locked alembic heads
Get-Content -Raw "$ev/inspect_m2.py" | uv run --offline --locked python -B -
Get-Content -Raw "$ev/settings_m2.py" | uv run --offline --locked python -B -
uv run --offline --locked python scripts/tasks.py validate-ai --json-report "$ev/validate-ai.json"
Get-Content -Raw "$ev/docs.py" | uv run --offline --locked python -B -
git -c safe.directory=D:/Code/async_payment_gate diff --check
git -c safe.directory=D:/Code/async_payment_gate diff --cached --check
git -c safe.directory=D:/Code/async_payment_gate status --short --untracked-files=all
```

- Alembic reports 0003_webhook_destination_policy as sole head. Offline SQL rendering of 0001 using project metadata gave the double-prefixed CHECK name above. This is generated SQL, not live catalog evidence. Verify against real PostgreSQL in M3. PostgreSQL 18 references are linked in the ADR.
- Existing OutboxSettings accepted zero, -1, 1e100 and infinity for delays. 891 bounded calculations across base and cap extremes and k=1..99 fit datetime. Largest uncapped product about 9.9942e36. A top-level OUTBOX object supplied batch 9 despite OUTBOX_BATCH_SIZE=17, confirming the precedence risk.
- First temporary path-check script exited 1 because it expected five new paths. Corrected the external checker to compare the four exact proposed paths, then reran successfully. Structural validation, local file link resolution, current path checks, proposed path classification, direct whitespace checks on both untracked files, Git diff checks and status cover documentation only. No application verification claim.
- Future verification order after approval: isolate the baseline RED, record its assertion and tested SHA, obtain GREEN on identical assertions, run targeted locked pytest with integration markers, then uv run --locked python scripts/tasks.py check and authorized check-all with external reports. Follow [quality gates](../../development/quality-gates.md) and [CI](../../development/ci.md). Retain test counts, skips and revision. Require independent implementation review and actual hosted jobs for future acceptance.

## Risks and open questions

The accepted design leaves TD-008, TD-009, TD-014 and D2 independent. TD-015 tracks the blocked publication window. Quarantine can accumulate during outages. Operator response, deployment coordination and database privileges remain operational responsibilities. A prior send may survive any rollback. Historical stored errors can be sensitive. The migration refuses reversal. No claim of production recovery, exactly-once publication or verified human identity.

## Progress and decision log

- 2026-12-18 M3. Maintainer accepted M2 and ADR-0009, authorized the 22-path manifest, real disposable PostgreSQL and RabbitMQ checks, historical test pinning and a separate deadline follow-up. Require N+1 baseline evidence before production edits, independent implementation reviews, final locked gate and external hashes. M4 was then pending.

- 2026-12-18 M1. Confirmed baseline defect, temporary bounded reproduction and locked library behavior. Independent architect, database and messaging discovery reviews identified committed-only accounting, generated identity defaults, legacy checks, stale redrive races and return semantics.
- 2026-12-18 M2. Maintainer accepted M1 and selected the design direction. Added Proposed ADR-0009 and replaced provisional acceptance criteria and M1 options with the M2 contract and manifest.
- Independent read-only architect and messaging reviews found no transaction-model blocker. Clarified request matching across rows, mandatory reconciliation for recorded uncertainty, parent JSON conflicts, strict pre-coercion attempt checks, return semantics and blocked-await controls.
- Database review found a concrete future regression in tests/test_webhook_delivery_db.py:306–317 if 0004 refuses downgrade. The proposed manifest pins both legacy targets and adds separate populated head coverage. Also require allowlisted non-null quarantine diagnostics and disabled SQL echo. No schema or test edit in M2.
- Test engineer confirmed this separation and requested deterministic redrive contention, same-token races across rows, actual broker binding and explicit fixture isolation. Incorporated in the matrix. Reviews address architecture only. M3 must verify the proposed remedies.

### M3 implementation and review

Evidence is outside Git at D:/Code/async_payment_gate-verification-evidence/TD-006/M3-20261218-165530-93b1a8. commands.txt records the locked runs. Temporary UV_CACHE_DIR and offline mode used throughout. Master, origin/master and live remote matched the baseline. Initial index empty, only the M1 plan and M2 ADR untracked. Docker 29.9.3 doctor exit 0. Python 3.13.18, uv 0.13.7, SQLAlchemy 2.1.8, Alembic 1.20.1, FastStream 0.7.8, aio-pika 10.2.3, aiormq 7.2.5, Pydantic 2.14.3, pydantic-settings 2.16.2, pytest 9.2.0 and Testcontainers 4.15.0. Alembic head before edits was 0003_webhook_destination_policy.

- red.log and red.xml, exit 1. Before production edits all three cases failed at the N+1 assertion. PostgreSQL retained pending/2, pending/21 and pending/101 with matching message and event identifiers and a published neighbor. green0.log exit 0 showed quarantined/1, /20, /100. New functionality cases are specification tests.
- wire.log exit 1 exposed a test trying to mutate frozen settings. Replaced the whole snapshot. focus.log exit 1 revealed that Alembic fileConfig disabled the in-process relay logger and a connection was retained after an injected commit reply loss. Re-enable the test logger in the fixture scope and assert the checked-out count. pool.log exit 1 reproduced one outstanding connection. Independent session and transaction scopes in scripts/outbox_admin.py close the session before receipt reconciliation. focus2.log exit 0, 67 passed, including zero pool checkout after commit faults. The database engineer independently re-reviewed that correction and the passing evidence.
- Lock audit. Creation inserts payment before outbox. Consumer locks payment and writes eligible webhook intent. Relay locks outbox only. Redrive reads the payment key then locks payment, outbox and finally inserts a receipt. No application deletion path located. Parent deletion cascades to outbox and preserves independent receipts. No new reverse lock dependency found. Race tests observed actual blocking via pg_blocking_pids and exercised uniqueness across distinct rows.
- Six independent read-only reviews covered architecture, code, PostgreSQL, messaging, administrative security and regression design. No outstanding architectural blocker. Added cases for pre-send cancellation, unresolved receipt recovery, due and future legacy counts, raised limits and same-exception origin differences. Worker settings are immutable in each poll. SQL echo and verbose logging must remain disabled. The database role can be shared. No additional authentication mechanism or audit immutability guarantee.

- green.log and green.xml exit 0. Final focused run passed 75 tests with zero skips. RabbitMQ 4.4.0 observed two matching fresh deliveries after uncertainty and redrive, two after rollback and one when commit succeeded but the reply was lost. PostgreSQL 18.6 confirmed transactional 0004 and explicit downgrade refusal. These are isolated results. No general routing or physical attempt guarantee.

### M3 final candidate, 2026-12-19

On resumption the 22-file SHA-256 manifest matched the reviewed candidate from December 18. The test engineer confirmed the final 75-case run including both due and future legacy inputs and recovery additions. No code change followed the full gate.

PowerShell from repository root with the M3 evidence directory above as $ev. Used temporary UV_CACHE_DIR td006-m3-93b1a8, UV_OFFLINE=1 and PYTHONDONTWRITEBYTECODE=1. The existing network-isolated IPv6 test used the inspected TD-005 image. No changes to test thresholds, test selection or dependency versions.

```powershell
$env:WEBHOOK_TEST_IPV6_IMAGE = 'sha256:a208a801f86c68ab6afa526f8820b8fd52945dfd180bb4de22d3facfe9d3f94b'
$env:PYTEST_ADDOPTS = '-v'
uv run --offline --locked python scripts/tasks.py check-all --json-report "$ev/gate.json"
```

All nine tasks returned 0. Python and uv probes, Ruff lint, format check (126 files), strict mypy (62 sources), unit, validate-ai, Docker and integration passed. gate.log recorded 260 unit and 165 integration passes, zero skips, one unit warning and 67 integration warnings from deprecated interfaces. TD-005's gate3.json recorded 240 and 131 with zero skips. All three healthy load cases passed with the original thresholds. This is local evidence only. No hosted job executed for the uncommitted M3 candidate.

The gate manifest SHA-256 is ed070eab0cd6b931c20b3793a7319bf5cdbcc933862363f9b73ef590f6c23984. Only this plan changed afterward to record results. Compare gate-manifest.txt and final-manifest.txt in the evidence directory. Container IDs matched before and after the gate (six existing, zero additional). The evidence package retains focused JUnit and command logs. The repository task runner cleans up its own temporary JUnit files. The final validation covers structural checks, Markdown links, paths, untracked whitespace, exact scope, hashes, unstaged and cached diffs and status.

### M4 verification and local acceptance on 2026-12-19

Permanent evidence directory: `D:/Code/async_payment_gate-verification-evidence/TD-006/M4-20261219-211733-c714e9/`. The adjacent M3 directory remains unchanged. See index.md, acceptance.csv, review.md, supplement.log, final-validation.log, staging.csv and SHA256SUMS. The CSV expands each AC into exact pytest identifiers, implementation, observations, source artifacts, candidate, limitations and local decision. The M3 manifest SHA-256 is `6fa498fb292a817b6f1f8e343f4d2da3b1ad065a6812c3fba1ec3d8bacc2dee2`. All 39 checksummed artifacts and 22 worktree paths matched before documentation closure. Local and remote master matched the accepted SHA with one worktree and an empty index. M3 gate vs accepted content differed only in this plan. No runtime, test, settings or migration edits followed. The nine-task gate was reconciled without repeating it.

**Acceptance**. All ten criteria in the verification matrix above passed local review. AC-1 uses the three baseline assertion failures and matching post-change passes. AC-2 through AC-9 use feature controls and fault injection with PostgreSQL 18.6, CLI calls, unit tests and actual RabbitMQ 4.4.0 observations where noted. AC-10 uses the M3 full gate, its complete collection and M4 supplementary measurements. Local completion follows the plan lifecycle and previous TD-005 precedent. Hosted jobs belong to the separate publication gate.

| Healthy case | Confirm to gateway max | Handler / checkout peaks per consumer | Webhook callback / notifier maxima | Result |
|---|---|---|---|---|
| duplicate-first | 3.784 s | 5 / 5 each | 33.556 / 34.810 ms | Passed |
| interleaved | 2.737 s | 5 / 5 each | 22.360 / 22.877 ms | Passed |
| ten jobs, two webhook workers | n/a | n/a | 27.390 / 28.596 ms | Passed in 0.289 s, five POSTs per worker |

M3 retained pass results without the printed timings. M4 measured the unchanged healthy profiles on isolated resources. Limits are 15 s confirmed enqueue to gateway, 1–5 handlers, at least five spare base connections per consumer, five webhook checkouts per process, one second per callback and notifier call, and five seconds for ten jobs. Webhook checkout peaks were five. The measurements use the existing controlled HTTP handler. They do not predict production performance.

- M4 cancelled CLI execution after audit flush before commit. No receipt or reset survived. The pool had zero checked-out connections after cancellation, subsequent success and replay. Together with M3 rollback, lost reply, fresh receipt and unresolved recovery checks this closes the original one-connection leak for the tested cases. The three load scenarios and this diagnostic passed separately from the M3 count, with no additional containers.
- Reviewed the legacy guard, sticky uncertainty, row and payload identity, request tuple, payment-first locks, independent receipts, admission and commit boundaries. M3 test isolation, cancellation, future legacy rows, higher limits and receipt recovery findings are covered by final GREEN. The historical webhook test has exactly two changed upgrade targets. The advisory locking implementation is unchanged. Downgrade refuses before DDL. See [operator recovery](../../operations/troubleshooting.md) for coordination with other writers and forward repair.
- A locked process with OUTBOX_MAX_FAILURES=7 loaded seven while the rendered Compose relay had only the four older settings. Verified configuration loading and rendering only. No live stack was changed. The operator cannot rely on a host variable propagating to the container.
- Independent read-only review confirmed the accepted candidate, lock protocol, prior finding closure and migration evidence. The runbook now distinguishes list and receipt generation fields, explains ineligible events and notes the effect of parent deletion. TD-008, TD-009, TD-014, TD-015 and D2 remain open for their own scopes.

## Handoff

- All four local milestones completed. Publication approval is pending. No staging, commit, push, PR, merge or deployment. The final candidate file hashes and exact proposed staging set are external to avoid hashing this plan into itself.
- On authorization reconcile the worktree and master with the final manifest. The plan was untracked before relocation. Include only its completed path. The evidence package contains the proposed message, PR title and English PR.md. Hosted Quality and Integration are Pending. Both must pass on the current PR head before merge.

## Closure

TD-006 resolved in scope locally on 2026-12-19. Remaining risks include duplicate publication and external effects, lost uncommitted evidence, prolonged outage backlog, blocked publication and operator-dependent recovery. Administrative access depends on existing DB privileges. Receipts do not prove personal identity or tamper resistance. Standard downgrade is intentionally unavailable.
