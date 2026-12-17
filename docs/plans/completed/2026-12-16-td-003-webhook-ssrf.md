# TD-003. Webhook SSRF

- Task ID: TD-003
- Status: Completed
- Created / updated: 2026-12-16 / 2026-12-17
- Baseline: master @ 42efa30461be2f89893ce028ecdd8086b842f2e2
- Related issue / ADR / limitation: [TD-003](../../engineering/known-limitations.md), [ADR-0004](../../decisions/ADR-0004-payment-concurrency.md), [ADR-0005](../../decisions/ADR-0005-durable-webhook-delivery.md), completed [TD-001](../completed/2026-12-07-td-001-payment-concurrency.md) and [TD-002](../completed/2026-12-15-td-002-webhook-delivery-reliability.md).

## Objective and acceptance criteria

M3 local evidence is recorded below. M4 local acceptance completed on 2026-12-17.

- [x] AC-1. Every prohibited destination produces zero destination TCP attempts and zero HTTP requests, including fallback, proxy, previously queued jobs and repeated reservations. Reject prohibited literals and userinfo before DNS.
- [x] AC-2. Each allowed new connection uses only an approved numeric endpoint from the checked answer set. No second hostname lookup, unchecked pool reuse, redirect or implicit proxy. Preserve Host, TLS SNI and certificate verification against the intended authority. Wrong certificates fail.
- [x] AC-3. One reservation authorizes at most one POST. Verify the approved denial transitions, exact counters, deadlines, crash recovery and stale completion fencing in PostgreSQL. Preserve the ADR-0005 healthy profile of ten jobs in five seconds under its stated conditions.
- [x] AC-4. Unchanged payment outcomes, eligibility, valid replay, response schema, exact JSON bytes and HMAC headers. No synthetic sensitive markers in worker diagnostics or stored delivery errors. Confirm approved demo behavior and production isolation separately.
- [x] AC-5. A committed denial at reservation n leaves failed with exactly n attempts and zero reschedules. Retryable DNS failure spends one slot, persists its safe code and retries only while budget remains. No late dials after cancellation.
- [x] AC-6. Preserve every legacy row, reject invalid job shapes and unsafe downgrade. Enforce all new attempts on queued jobs with no old sender overlap, including rollback.

## Scope and non-goals

M3 covers the approved manifest and isolated local verification only. No public API, broker, Compose file, infrastructure or deployment changes. No other debt remediation. No production inference or live destination probing. Preserve ADR-0001 through ADR-0003 observed behavior where still applicable (atomic outbox, broker retry separation and separate webhook outcome). ADR-0004 and ADR-0005 are accepted. Historical inline delivery and PENDING-only descriptions in supplied instructions, service guidance and payment skill predate merged work. Current code and completed plans establish row locking and durable recovery. Neither guarantees exactly-once effects.

## Current behavior and evidence

The following M1 observations describe the original master baseline. M3 changes and current verification appear below.

### Trust boundaries and data flow

1. Shared X-API-Key comparison guards creation and retrieval (app/api/security.py:15, app/api/payments.py:14–41). Authentication grants no destination-specific authorization. PaymentCreate.webhook_url accepts AnyHttpUrl (app/schemas/payments.py:20). PaymentService.create stores its string in payments.webhook_url, flushes, then commits with the outbox event (app/services/payments.py:32–59, app/db/models.py:91). A valid duplicate key returns the original payment without retargeting. The event carries identifiers, time and attempt, without the URL (app/schemas/events.py).
2. The consumer processes the emulator under the payment lock and commits a delivery intent with success or business decline (app/services/processing.py:40–65). No new intent on technical exhaustion or terminal replay. The job references the payment. Existing queued work can bypass any future intake-only check.
3. The independent worker claims or recovers, commits a reservation, then checks live ownership and remaining lease and loads the stored URL and payload before releasing DB resources (app/repositories/webhook_deliveries.py:83–139, app/webhook_worker.py:79–112). The default 30 s lease must exceed the overall 10 s deadline plus 5 s margin. HTTPX operation timeout defaults to 5 s. The notifier signs compact UTF-8 bytes containing payment ID, status, amount, currency, idempotency key and processed time. It posts once with X-Payment-Id and X-Signature, explicitly disabling redirects (app/services/webhook.py:24–41). Only 2xx succeeds. HTTP status failures are unsuccessful, transport errors and deadline expiry unknown. A separate fenced commit projects results. A lost commit response permits guarded persistence reconciliation.
4. pyproject.toml specifies HTTPX >=0.27. Installed versions match uv.lock for HTTPX 0.28.1, httpcore 1.0.9, AnyIO 4.16.0 and Pydantic 2.14.3. Worker startup creates one AsyncClient with timeout only (app/webhook_worker.py:162). HTTPX _client.py:1373,1399 and _utils.py:31–48 enable system proxy discovery including HTTP_PROXY, HTTPS_PROXY, ALL_PROXY and NO_PROXY. Proxy selection can change both the TCP peer and resolver. No explicit Compose proxy policy was found. Actual deployment settings are unknown.
5. Direct AsyncHTTPTransport passes raw host and port to the httpcore pool (httpx/_transports/default.py:300,374–394). On a new connection httpcore/_async/connection.py:124,151 and _backends/anyio.py:115 delegate TCP to AnyIO and use the original hostname for TLS by default. anyio/_core/_sockets.py:216–256 handles numeric addresses or getaddrinfo and staggered address attempts via the asyncio backend. A pooled connection may skip resolution. No destination policy mediates those paths.

### Findings and confidence

- High, confirmed missing control. A caller with a valid key and fresh payment can direct a signed POST to a worker-reachable HTTP service, including loopback, private Compose peers, internal DNS, link-local or reserved space. Impact depends on routing, TLS, allowed methods and receiver behavior. An internal service trusting network origin could process a request. Status and attempts offer coarse feedback. No arbitrary request body, arbitrary method, direct response body read or successful access to protected infrastructure was established. HMAC authenticates bytes to the receiver and supplies no destination authorization or HTTP confidentiality.
- High, conditional. Hostname checks alone leave address changes between check and dial, mixed A/AAAA answers and fallback uncontrolled. IPv4-mapped IPv6, scoped IPv6, alternate numeric forms and parser disagreement can defeat text comparisons. A proxy may resolve independently. These are design risks. No rebinding or live proxy experiment was performed. No redirect follow was observed.
- Medium, confirmed data handling with conditional exposure. Userinfo can produce Basic authorization (httpx/_client.py:469–471). The authenticated GET returns the stored URL including any sensitive components (app/schemas/payments.py:44). SQL echo/debug settings, validation responses and receiver logs deserve separate care. scripts/webhook_receiver.py:10–15 prints the signature and body. Use synthetic data only. Worker logging suppresses HTTPX INFO and records coarse outcomes (app/webhook_worker.py:37,121). Blocking dispatch alone cannot remove stored URL secrets.
- Medium, potential. HTTPX InvalidURL is outside HTTPError (_exceptions.py:271). A malformed stored authority or malformed redirect metadata could escape expected error handling and affect worker supervision. Verify before classifying as reproduced. Shared client cookies may persist across matching destinations (_client.py:368,1737). Assess credential isolation without expanding into unrelated logging or cookie redesign.

### Local reproduction and compatibility

An in-memory Python probe passed synthetic PaymentCreate URLs through WebhookNotifier.send using MockTransport, trust_env disabled and a synthetic signer. IPv4 loopback, IPv6 loopback, mapped loopback, Compose demo and userinfo inputs yielded five mock requests, one Authorization header and five http_status_307 outcomes with no follow-up. This bypassed API, DB, DNS and sockets. It confirms dispatch behavior only.

docker-compose.yml:131–153 starts the worker separately and publishes the demo profile receiver at port 9000. [Local setup](../../development/local-setup.md) and README use http://webhook:9000 inside Compose. A host worker can reach a published local receiver via loopback. Container loopback names the container itself. A public-only policy blocks both demo routes. Static compatibility analysis only.

## Proposed approach and decisions

### Architecture comparison

| Option | Guarantee and remaining bypass risk | Complexity and dependencies | Operations |
|---|---|---|---|
| URL validation | Reject disallowed schemes, credentials, malformed ports and literal addresses. Names can resolve internally later. | Low, current parsers | Intake rejection changes 422 and replay behavior. Old jobs remain. |
| Resolve and filter | Classify all observed answers. Separate hostname dial permits rebinding. | Moderate, async OS resolver and stdlib | DNS latency and mixed-answer failures. Split DNS varies by worker. |
| Connection enforcement | Constrain every attempted numeric peer before connect. Post-connect inspection alone is too late. Routing or NAT may still translate it. | High, requires a controlled dial path | Must preserve TLS identity, pool boundaries and deadlines. |
| Custom transport or resolver | A backend can bind the vetted set to actual dials. A preflight resolver alone cannot. Proxy mounts or alternate paths can escape it. | High, adapter maintenance and version tests. Direct httpcore use would need explicit dependency review. | Preserve HTTPX errors, cancellation, lifecycle and certificates. |
| Exact destination allowlist | Limits caller choice by normalized scheme, host and port. DNS compromise and unsafe approved services remain. | Moderate, configuration and ownership | Strong fit for fixed partners, restricts arbitrary registrations. |
| Network egress restrictions | Independently limit routed traffic within enforced coverage. Rules may miss host-local traffic, IPv6 or permitted proxy tunnels. | High operational cost, no Python package | Worker needs DB and DNS. Network rules alone may permit access to those ports. |
| Combined controls | Application constrains intent and dial, infrastructure limits reach after defects. Shared misconfiguration remains possible. | Highest coordination, separate infrastructure approval | Prefer for untrusted callers. Verify actual route coverage in each environment. |

### M2 accepted direction

[ADR-0006](../../decisions/ADR-0006-webhook-destination-policy.md) is Accepted. It replaces the M1 scheduled-rejection suggestion. The maintainer selected terminal denial, secure defaults, connection enforcement, narrow opt-in development exceptions and no grandfathering. M1 alternatives above remain historical comparison.

Validate the stored authority in the reserved attempt before constructing a request. Validate every normalized answer before any dial. A single-use core backend dials only the approved numeric tuple, preserving HTTPX origin, Host and TLS verification. No proxy, redirects, cookies across attempts or connection reuse. DNS and HTTP share the worker deadline after DB release. Existing pending jobs use current policy. Drain all old senders before migration and startup. Pause delivery on unsafe rollback.

A committed policy rejection consumes exactly the current reservation and ends failed immediately. Retry temporary resolution failures using the saved schedule. Only distinct EAI_NODATA is terminal among system resolver errors. The two baseline checks cannot represent early failure. Preserve the maximum, counters, all nonterminal shapes and ownership guard. The ADR defines the exact CHECK delta, refusal to downgrade incompatible rows and public failed meaning.

## Approval record

| Decision / scope | Status | Evidence / date |
|---|---|---|
| M1 discovery and independent review | Approved | Maintainer accepted results 2026-12-16 |
| M2 architecture proposal and plan only | Approved | Maintainer request 2026-12-16 |
| Five policy directions | Approved | Secure by default, connection enforcement, terminal denial, explicit development pins, all future attempts |
| ADR-0006 and M2 closure | Approved | Maintainer accepted after successful M3.0 checks, with ambiguous DNS negatives retryable |
| Explicit httpcore 1.0.9 and two-check migration | Approved | Locked compatibility and need for new terminal shapes confirmed before production edits |
| M3 RED, implementation and isolated resources | Approved | Maintainer M3 instructions, 2026-12-16 |
| M4 and closure | Approved | Maintainer accepted M3 and authorized local closure on 2026-12-17 |

## Execution milestones

| ID | Task | Owner / allowed paths | Dependencies | Status |
|---|---|---|---|---|
| M1 | Discovery and read-only review | Main agent, this plan | Verified master | Accepted |
| M2 | Proposed decision, architecture and security reviews | Main agent, ADR-0006 and this plan only | M1 acceptance | Accepted |
| M3 | Baseline RED, migration, transport and worker integration | Main agent assigns one writer per approved path | Decision, manifest and explicit authorization | Locally verified |
| M4 | Maintainer acceptance and closure decision | Main agent coordinates | M3 | Completed |

### Actual M3 manifest

Paths are relative to the repository. The scope includes 19 modified tracked files and seven unstaged new files, including this plan and ADR-0006.

| Area | Files and responsibility |
|---|---|
| Dependency | pyproject.toml and uv.lock for direct httpcore==1.0.9 declaration and metadata only. Stop for unexpected package or version changes. |
| Policy | New app/services/webhook_destination.py for parsing, immutable validated targets, resolver, result taxonomy and classification. app/core/config.py for strict worker-only rules. |
| Transport | New app/services/webhook_transport.py for one-shot HTTPX adapter, public core backend, bounded numeric fallback, verified context wiring and safe exception mapping. |
| Dispatch | app/services/webhook.py for pre-auth checks, signing and per-attempt factory. app/webhook_worker.py for production factory, startup validation, phase deadlines and shutdown. |
| Storage | app/db/models.py, new alembic/versions/0003_webhook_destination_policy.py and app/repositories/webhook_deliveries.py for outcomes, checks and guarded completion. |
| Policy tests | tests/test_config.py and new tests/test_webhook_destination.py for strict defaults, parser, classifier and resolver. |
| Wire tests | New tests/test_webhook_transport.py for socket/TLS fixtures, real adapter and fallback. Generate short-lived synthetic CA and certificates with local OpenSSL in a temporary directory. Missing capabilities block this evidence. |
| State and compatibility | tests/test_webhook_delivery_db.py for migration and job guards. tests/test_payments_db.py for worker outcomes and existing notifier fixture. tests/test_payment_concurrency_load.py and tests/test_rabbit.py for client factory call sites and unchanged compatibility assertions. Run existing tests/test_api_payments.py unchanged. |
| Operator guidance | .env.example, README.md, docs/architecture/webhook-delivery.md, docs/operations/configuration.md, docs/development/local-setup.md, docs/engineering/known-limitations.md. Explicit Compose worker environment override documented without Compose edits. |
| Records | docs/decisions/README.md for indexing, ADR-0006 and this plan for approval and evidence. Preserve prior ADRs. |

No API, producer, broker, shared fixture, Docker networking or production infrastructure changes. Production migration remains unauthorized. Publication, deployment and real infrastructure changes require independent authorization.

## Verification matrix

| Acceptance criterion | Command / evidence | Result | Details |
|---|---|---|---|
| M1 baseline | git ls-remote origin refs/heads/master and local rev-parse | Passed | Same SHA, initially clean |
| M1 dispatch | .venv Python -B synthetic mock probe | Passed | Exit 0, five mock requests. No network guarantee |
| M1 plan | .venv/Scripts/python.exe -B scripts/tasks.py validate-ai | Passed | Exit 0, zero issues. Initial uv wrapper exited 1 on cache access. Six links and 26 path references checked at M1. |
| M2 reconciliation | git status and rev-parse HEAD | Passed | Same baseline and local origin/master. Only the M1 plan present before edits. |
| M2 interface feasibility | Local Python -B introspection and source inspection | Passed | Python 3.13.18, HTTPX 0.28.1, httpcore 1.0.9, AnyIO 4.16.0. Verified exported backend signatures and SSL context flags. No wire proof. |
| M2 locked wrapper | uv run --locked --no-sync python scripts/tasks.py validate-ai | Blocked | Exit 1 before runner startup. Access denied opening the user uv cache .lock. No full locked environment verification. |
| M2 structural validation | .venv/Scripts/python.exe -B scripts/tasks.py validate-ai | Passed | Exit 0, Python 3.13.18, zero issues, existing environment without sync. |
| M2 documentation | Local Python link, path and whitespace checks plus git diff --check | Passed | Exit 0. Eleven relative links resolved. Of 29 referenced paths only five proposed new files absent. Both documents untracked, checked directly as Git diff excludes them. |
| M3.0 | Locked sync, lock check, pip check, doctor --require-docker and alembic heads | Passed | Docker Desktop desktop-linux, single 0003 head. Docker access required running outside the restricted sandbox. |
| AC-1, AC-2 | RED to GREEN, controlled records, real TCP, TLS and redirect/proxy traps | Passed | IPv4 on host, successful IPv6 fallback in isolated Linux. No forbidden connection. Valid original authority and certificate, untrusted or mismatched TLS refused. |
| AC-3, AC-5 | Disposable PostgreSQL, worker and lease tests, TD-001 and TD-002 load profiles | Passed | Terminal and uncertain transitions, prior unknown, DNS backoff, timeout phases and unchanged healthy thresholds. Existing healthy load harness uses a controlled HTTP double. |
| AC-4 | API, replay, HMAC, redaction, demo and default rejection | Passed | Actual worker process verified separately in isolated Compose. |
| AC-6 | Populated upgrade, downgrade and re-upgrade, incompatible downgrade guard, stop and drain | Passed | Preserved in-flight snapshot, invalid shapes refused, no replay. Rollback rehearsal stopped at paused delivery. |
| M3 review | Independent code and security review and follow-up | Passed | Two findings fixed, two focused regressions GREEN. |
| M3 targeted repeat | uv run --locked pytest tests/test_webhook_transport.py tests/test_webhook_destination.py tests/test_webhook_delivery_db.py tests/test_payments_db.py -vv --tb=short -p no:cacheprovider --junitxml %TEMP%/td003-evidence/security.xml | Passed | 130 passed, zero skipped. security.log and security.xml record this overlapping subset separately. |
| M3 gate | uv run --locked python scripts/tasks.py check-all --json-report %TEMP%/td003-evidence/full.json | Passed | Exit 0, 9/9 tasks. 219 unit and 109 integration passed, 0 skipped. Deprecation warnings remain. |
| M3 documentation | validate-ai, git diff --check and direct link and new file checks | Passed | 0 structural issues. Seven untracked files checked directly for whitespace and conflict markers. |

### Deterministic RED and failure matrix

First run behavioral assertions against unchanged master with isolated dependencies. Exercise the real startup wiring using a controlled worker slot and stubbed DB boundaries where appropriate. Avoid a baseline failure caused solely by importing proposed modules. Capture first failing assertion and counts. Keep existing passing controls. Add seam-specific unit tests once the seam exists. Never send a packet outside the fixture. Use a deny-by-default socket guard allowing only allocated fixture endpoints and disposable DB/broker connections. Synthetic public IPs terminate at recording doubles. Never forward a public or protected target to the OS for testing.

| AC / layer | Forced condition and synchronization | Expected evidence |
|---|---|---|
| 1 / parser and recording dialer | Boundaries of every ADR prefix, flag exceptions, IPv4-mapped variants, alternative numbers through Pydantic and stored input, IDNA, scope, userinfo, malformed authority, zero/overflow ports | Denied literal or credentials yield zero resolver calls and dials. Baseline has no guard. Canonical positive controls pass. |
| 1, 2 / controlled resolver and recording TCP | Alternate answer order, duplicates, forbidden last, malformed family/port, empty set, changed answers gated by events | No partial dial for mixed sets. One lookup per name per attempt. Numeric-only delegates in order. Force first connect failure, prohibit retries after stream acquisition. |
| 2 / real sockets required | Start isolated loopback listeners and use test-only approved fixture addresses through the real transport. Permit only designated test sockets. Script a second resolver response pointing at a trap, block at validation barrier, then change DNS. Count accepted sockets, local endpoint, peer and hostname lookups. | Intended listener only. No second name lookup. A new reservation with prohibited answers opens no socket even if the first server offers keepalive. Concurrent same-name jobs with different snapshots cannot swap peers. Exercise IPv4 and IPv6. |
| 2 / real TLS required | Controlled DNS name, trusted ephemeral CA, SNI callback, wrong SAN, untrusted CA, IP SAN, forced first TCP refusal then allowed fallback | Original Host and SNI, verified chain, one valid POST, zero POST on TLS failure, no post-TLS fallback. Test-only trust injection never disables verification. |
| 2, 4 / real sockets and controlled responses | Trap proxy via HTTP_PROXY, HTTPS_PROXY, ALL_PROXY and NO_PROXY variations. Redirect to trap for 301/302/303/307/308 and malformed Location. Set a response cookie. | Zero proxy and redirect connections, no carried cookie. Classify 3xx as unsuccessful. Verify exact compact bytes and HMAC against captured content. |
| 3, 5 / controlled resolver and real worker with disposable PostgreSQL | Gate DNS, dial, TLS and read independently. Use event barriers, bounded waits and monotonic deadline. Cancel and stop workers with active slots. | No DB checkout while waiting. DNS timeout gets resolution code, later timeout unknown. No delayed dial after resolver release. Saturate all DNS permits with blocked threads and verify no queued growth before releasing them. Cleanup and expiry recovery preserve the reserved number. |
| 3, 5 / PostgreSQL | Jobs seeded before policy change, first and later rejection, negative name, EAI_AGAIN then success, final timeout, uncertain completion commit, expired token and competing owner. Advance due times explicitly. | Fresh session checks exact job and projection, null ownership on terminal, no future eligibility after durable rejection. Zero forbidden POSTs. Stale writes affect neither row. Preserve terminal jobs. |
| 4 / configuration and isolated demo sockets | Invalid, duplicate or broad entries, missing pins, mixed pin set, changed receiver address, wrong scheme or port, DEBUG on. Use explicit isolated Compose override and host exception separately. | Default deny. Only pinned demo authority passes. /hook delivers once, /flaky succeeds on third, /fail exhausts. Capture worker logs and DB errors for synthetic URL, credential, query, header and exception markers. |
| 6 / disposable PostgreSQL | Fresh head and populated 0002 upgrade, all valid legacy shapes, forbidden early ordinary failure, NULL, policy outcome in pending, downgrade with and without new outcomes | Constraints match model, old rows intact, invalid shapes rejected, incompatible downgrade refused without mutation. Verify advisory locking, single head and no enum or index drift. |
| 3, 4, 6 / integration and release rehearsal | Reuse TD-001 and TD-002 tests, real isolated broker where applicable, two-worker healthy and expiry profiles. Rehearse pause, drain, migration and rollback with restart disabled. | Preserve payment locking, ACK, replay and eligibility. Ten healthy jobs in five seconds under ADR-0005 conditions. No overlapping versions or legacy restart. |

Real socket tests may inject a test-only resolver/classification fixture to map a controlled TLS name to isolated loopback. Keep the actual numeric backend and certificate checks intact. Pair with unmodified production policy denial tests and an end-to-end allowed local exception. No shipping test bypass. MockTransport can verify serialization and response mapping only.

The local Full Quality Gate included all checks in the smaller gate. No hosted CI or production validation is implied.

## Risks and open questions

A distinct no-data answer may reflect a temporary deployment error. The OS resolver can leave bounded background work after timeout. Host-local routes, trusted development pins, plain HTTP, buffering of large responses and ambiguous earlier sends remain residual risks. Native Windows IPv6 connections remain unavailable on this machine. The tests used isolated Linux IPv6. No infrastructure mitigation was deployed.

## Progress and decision log

- 2026-12-16. M1 verified remote master and reviewed merged work. Independent review confirmed the missing control, proxy and credential behavior and exhaustion constraint.
- 2026-12-16. Maintainer accepted M1 and authorized M2 only. Independent architect confirmed the two-check change and guarded downgrade. Local parsing showed that Pydantic can remove empty userinfo before storage. Python reported multicast examples as global, requiring explicit exclusions. Independent read-only security review found adapter exception translation, scoped and mapped answer handling, DNS admission and deadline gaps. ADR now specifies these controls and records response buffering risk. Verify malformed responses and wrong certificates leave sibling slots operational. Static review found pinning, TLS identity, pool isolation, constraints and paused rollback coherent. No application edits.

- 2026-12-16. Maintainer accepted M2 subject to preflight and authorized M3 only. Local HEAD and git ls-remote origin refs/heads/master both returned 42efa30461be2f89893ce028ecdd8086b842f2e2. Only the M1 plan and M2 ADR were untracked before RED. Set process-local UV_CACHE_DIR to %TEMP%/td003-uv-cache, without changing global configuration or removing locks. uv sync --locked, uv lock --check and uv pip check succeeded. Locked Python 3.13.18, HTTPX 0.28.1, httpcore 1.0.9 and AnyIO 4.16.0 allow the public backend implementation. Repeated synchronization after adding the direct requirement. Lock diff adds only the two project metadata entries.
- 2026-12-16. RED before production edits. `uv run --locked pytest tests/test_webhook_transport.py::test_worker_denies_loopback_before_connect -q --tb=short` failed at `assert (len(accepted), posts) == (0, [])` with `(1, [True]) == (0, [])`. The real worker main constructed the client. A test replaced the polling loop and signal registration, then invoked the notifier against an ephemeral local IPv4 listener. It observed one connection and one POST /hook. The identical command passed after enforcement with zero connections, zero POSTs and policy_rejected. No live targets.
- 2026-12-16. Implemented the manifest. The entry point constructs SecureSender. The signed POST callable lets existing tests supply controlled clients. A bounded thread pool retains capacity until the OS lookup finishes. Only distinct EAI_NODATA is definitive. EAI_NONAME cannot identify NXDOMAIN reliably on this interface. The migration replaces exactly the two approved checks, preserves the job rows and guards downgrade under lock.
- 2026-12-16. Targeted integration and wire run initially returned 127 passed and one IPv6 failure. Native Windows ::1 denied even a direct socket with WSAEACCES 10013, including outside the sandbox. The same IPv6 test ran in a local Linux image via WEBHOOK_TEST_IPV6_IMAGE with no external network, current app and test mounted read-only. Source image payment-service:local contained the same Python and three HTTP package versions. Added only locked pytest packages from the local environment to the temporary test image, outside the project. IPv4 and IPv6 fallback then passed. This proves native Linux IPv6, not native Windows IPv6.
- 2026-12-16. Independent code review reproduced a TCP stream leak on cancellation during TLS negotiation. Security review identified invalid stored IDNA A-labels reaching DNS. Both new regressions failed before corrections and passed afterward. Retain the raw stream for cancellation cleanup and validate A-labels against Pydantic before lookup. Follow-up reviewers found no remaining static blockers. Regression command `uv run --locked pytest tests/test_webhook_transport.py tests/test_webhook_destination.py -k 'xn--a or tls_cancel' --tb=short -p no:cacheprovider`.
- 2026-12-16. Runtime smoke used project td003-39edf7d0dce7, Compose demo profile, no published ports, disposable PostgreSQL tmpfs, current app and migration sources mounted read-only and existing local dependency image. Ran upgrade head, seeded synthetic queued jobs and used python -m app.webhook_worker. Default rejection ended failed at 1. Stopped the worker and verified exit. Enabled only the inspected receiver IP on webhook:9000. Hook delivered at 1, flaky delivered at 3 and fail exhausted at 3. The blocked row stayed terminal at 1. Drained the new worker, verified no active sender and removed this fixture. No legacy sender was started.

- 2026-12-17. M4 audit matched all 26 M3 hashes and paths, including all seven untracked files. HEAD, master and origin/master matched the recorded baseline. The index was empty of changes. Only plan evidence postdated the final gate among M3 inputs. Both review regressions appear in the final 130 passing XML cases. No implementation, dependency or test inputs changed. No repeat of the full gate was needed.
- 2026-12-17. Both independent reviewers identified obsolete rollback advice. Removed the legacy restart procedure and documented latest-result semantics in architecture and troubleshooting. Both reviewers confirmed resolution. The final change set adds troubleshooting guidance to the M3 manifest, amends README and architecture, updates the registry and ADR link, and archives this same plan. No other debt item changed.
- 2026-12-17. A supplemental local probe observed zero dials for DEBUG and a changed demo pin. After cancellation and timeout, each still-running lookup retained its only permit. Ten further submissions per case were refused. No late connection occurred. The exact host pin control reached the same local listener once. See M4/probe.py and probe.log.

## Handoff

- Last completed milestone: M4 final local acceptance.
- Current working tree / relevant changes: Unstaged implementation and documentation. No publication or deployment.
- Next action: Wait for explicit publication authorization. Confirm the final manifest and review all untracked files before staging.
- Pending approvals / blockers: Publication is separate. Hosted Quality and Integration must pass before merge.
- Checks to rerun: Reconcile the baseline and SHA-256 manifest. Repeat affected checks if inputs change. Use isolated Docker and a working IPv6 environment.

## Closure

Resolved in scope on 2026-12-17. The local gate passed 9/9 with 219 unit and 109 integration passes. The overlapping security suite passed 130 cases. Zero skips. M4 used targeted verification for remaining evidence gaps, final validate-ai and documentation and whitespace checks. Hosted CI has no result for this unstaged tree.

The evidence package at `D:/Code/async_payment_gate-verification-evidence/TD-003/20261217-111513/` includes M4/acceptance-matrix.md, the verified M3 inputs, final manifests and separate evidence checksums. The existing job records the latest result, with no attempt history. A later policy denial replaces an unknown marker and cannot disprove earlier delivery. Preserve the remaining risks in ADR-0006, including routing, HTTP plaintext, stale pins, background lookups and response buffering. Keep dispatch paused during unsafe rollback.
