# Plan: AI-ready infrastructure stabilization

- Task ID: AI-READY-STABILIZATION
- Status: Awaiting approval
- Created / updated: 2026-12-09
- Baseline: `master` at `9dc81dcff833a472aba5a8a34b483e9069abaf9c`, with staged, unstaged and untracked infrastructure changes.
- Related issue / ADR / limitation: final AI-ready audit on 2026-12-09, [known limitations](../../engineering/known-limitations.md), [quality gates](../../development/quality-gates.md), [CI](../../development/ci.md).

## Objective and acceptance criteria

Resolve blocking audit findings and demonstrate reproducibility of the AI-ready infrastructure.

- [x] AC-1 (M1): reproduce and fix the local gate failures, verify the RabbitMQ Management API mapped port with isolated Testcontainers, and complete independent review.
- [x] AC-2 (M2): remove mandatory skill cycles, reconcile instructions, commands, docs and role boundaries, and pass independent review and local verification.
- [x] AC-3 (M3): cover approved validator and pytest evidence gaps with regressions, and exercise Codex skill routing and activation.
- [ ] AC-4 (M4): verify the full agreed revision from a clean checkout with locked synchronization and successful gates. Exclude local files, secrets and generated reports.
- [ ] AC-5 (M5): confirm Quality and Integration on the tested revision using CI logs and artifacts. Record merge policy.
- [ ] AC-6 (M6): reconcile all evidence and risks, then record final acceptance and move this plan to completed/ when closure conditions are met.

## Scope and non-goals

- In scope: M4.2 preparation of the approved index, independent staged review and this plan update. M1 through M3 and M4.1 are complete. Content corrections outside this plan, commit creation, clean-checkout verification and M5–M6 require separate authorization.
- Out of scope: TD-001, public contracts, application logic, deprecated API cleanup, new dependencies, external brokers, commit, push and deployment.
- Existing contracts and invariants to preserve: Ruff, mypy, pytest and AI Validation strictness. Use only authorized disposable resources for integration checks. Keep the main agent responsible for orchestration, final evidence, and plan updates.

## Current behavior and evidence

| Finding | Severity | Audit evidence | Acceptance | Milestone |
|---|---|---|---|---|
| F1. Local gate fails | High | `scripts/tasks.py:52`, `scripts/validate_ai.py:60,85,95,104`, `tests/test_task_runner.py:44`, `README.md:212`, `tests/test_validate_ai.py:10` at audit time. Four lint diagnostics, three formatting targets, six mypy errors. | Pass the same gate at existing strictness. | M1 |
| F2. Management API uses a fixed host port | High | `tests/conftest.py:65,134`, `docs/development/ci.md:22` at audit time. Only AMQP exposed. | Use both mapped ports from the same container, verify broker suite and align CI docs. | M1, M2 |
| F3. HEAD omits infrastructure | High | `git status --untracked-files=all`, `git diff --cached --stat`, `git ls-tree -r HEAD .github`. Infra outside index, five empty staged instruction files, workflow absent from HEAD. | Complete agreed revision and gates from clean checkout. | M4 |
| F4. Mandatory skill cycle | Medium | `code-change-verification/SKILL.md:14` and `integration-testing/SKILL.md:21` at audit time. M2 also found a payment/messaging cycle. | Acyclic mandatory routing and preserved specialist work and verification. | M2 |
| F5. Validator false negatives | Medium | `scripts/validate_ai.py:49,72,84`, `docs/plans/PLAN-TEMPLATE.md:3`, `tests/test_validate_ai.py:19` at audit time. Empty instructions, root TOML, plan metadata and template-heading removal. | Decide and test required properties with isolated regressions. | M3 |
| F6. Green pytest status can hide skips | Medium | `scripts/tasks.py:75`, `tests/test_task_runner.py:43`, `AGENTS.md:126` at audit time. Exit 0 can hide skipped tests and JSON lacks counts. | Define acceptable skips, record counts and cover all-skipped and no-collection cases. | M3 |
| F7. Local IDE file in index and ignore gaps | Medium | `git ls-files -ci --exclude-standard`, `.gitignore:1,19`, `scripts/tasks.py:140` at audit time. `.idea/workspace.xml` staged, `.env.local` and arbitrary `report.json` uncovered. | Inspect final index and agree on local secret and report paths. | M4 |
| F8. README and command drift | Low | `README.md:104,221,390`, `app/main.py:28`, `app/services/webhook.py:50`, `bug-fixing/SKILL.md:22` at audit time. See TD-007. | Document unauthenticated health and three total webhook attempts. Route standard checks through the runner. | M2 |
| F9. Overlapping roles and repeated instructions | Low | `AGENTS.md:170`, architect, backend, database and messaging role definitions. | Explicit read-only planning and one assigned writer per file at shared boundaries. | M2 |

M1 preserved the Python preflight by naming the version threshold, fixed overly long expressions and nested conditions, clarified variable types and the subprocess mock path, and formatted the signature example and validator tests. The RabbitMQ fixture now publishes both ports, resolves both mappings from its container and uses a direct Management API request.

### Skill dependency graph

An edge means a required handoff when its stated scope applies. The graph includes conditional requirements, even when a particular task does not trigger them. Before the edits, stack traversal returned to an active node in two cases:

- `code-change-verification → integration-testing → code-change-verification` when real-service evidence was required. The return edge was a second invocation for reporting.
- `payment-processing → rabbitmq-messaging → payment-processing` for a broker change that also affects payment state or gateway semantics.

| Skill | Required successors after the edits |
|---|---|
| bug-fixing | payment-processing, transactional-outbox, rabbitmq-messaging, database-migration, integration-testing, according to the defect |
| code-change-verification | integration-testing for real-service or concurrency evidence, database-migration for schema/migration evidence |
| code-review | code-change-verification for requested or necessary safe checks, security-review for changed trust boundaries |
| database-migration | None |
| docs-sync | skill-maintenance for authorized instruction changes, code-change-verification when checks are needed |
| feature-development | code-change-verification, with payment-processing, transactional-outbox, rabbitmq-messaging, database-migration and integration-testing selected by scope |
| integration-testing | None |
| payment-processing | rabbitmq-messaging for broker changes, transactional-outbox for outbox changes |
| rabbitmq-messaging | None |
| refactoring | code-change-verification, with payment-processing, transactional-outbox, rabbitmq-messaging, database-migration and integration-testing selected by scope |
| security-review | code-change-verification for approved local checks, with payment-processing, rabbitmq-messaging or transactional-outbox selected by scope |
| skill-maintenance | None |
| transactional-outbox | None |

Discretionary recommendations include running a targeted test during iteration when helpful, selecting a relevant domain skill for additional context during review, and consulting the available instructions and source if a specialist skill is absent. Informational references include AGENTS.md, quality-gates.md, ai-validation.md, and source or test paths. Returning integration evidence and escalating payment-state impact are handoffs to the main agent and do not recursively enter a skill.

### M3 Git completeness

| Group | HEAD / index / workspace evidence |
|---|---|
| Root and four nested AGENTS.md files | Absent from HEAD. Staged empty blobs, with populated unstaged working copies. |
| 13 Skills and 8 Subagents | All present and untracked, none in HEAD or index. |
| Project Codex configuration | `.codex/config.toml` is staged as an addition, absent from HEAD. |
| Documentation, ADRs, plans and workflows | `docs/` is untracked, including both active plans and directory placeholders. README is tracked, with unstaged edits. |
| Runner, validator and infrastructure tests | `scripts/tasks.py`, `scripts/validate_ai.py`, `tests/test_task_runner.py`, and `tests/test_validate_ai.py` are untracked. |
| CI and lock configuration | `.github/workflows/ci.yml` is untracked. `pyproject.toml` and `uv.lock` are in HEAD. The working mypy scope in pyproject is unstaged. |
| Local files | `.env`, local AI overrides, standard report names and IDE state match ignore rules. `.idea/workspace.xml` is already staged despite the ignore rule. `.env.example` is tracked. `.env.local` and arbitrary `report.json` are uncovered. No secret values were read for this inventory. |

Closure recheck confirmed HEAD is still `9dc81dcff833a472aba5a8a34b483e9069abaf9c` and still lacks the full infrastructure. The workspace contains the expected infrastructure groups. The index has the Codex config addition, five empty AGENTS.md blobs, and ignored IDE state. `stage6-5-integration.md` is also untracked and needs disposition in the agreed revision inventory. The workspace gate applies to this mixed tree. Index cleanup and clean-checkout verification stay in M4.

### M3 validator coverage

F5 from the audit: empty instructions, invalid project TOML, missing plan fields and synchronized heading deletions previously returned zero issues in isolated mutations. The approved implementation checks nonblank required instructions, parses optional project TOML, and enforces an explicit minimum of five plan fields and eleven sections in both the template and plans. Additional template headings still apply to plans. The [plan contract](../README.md#structural-contract) defines the template-only placeholders and explicit absence values for baseline and related work.

| Validation rule | Documented guarantee | Positive test | Negative test | Actual result | Coverage gap | Proposed action |
|---|---|---|---|---|---|---|
| Required paths | File and directory existence; required instructions are nonblank | Complete temporary tree | Each required instruction missing or whitespace-only with a BOM | Enforced for all five instruction paths | Semantic instruction quality is outside scope | Review instruction content separately |
| Skill metadata | Restricted two-field profile, matching slug | Valid skill in complete tree | Missing/duplicate field, array, mismatched name | Correct acceptance/rejection | General YAML is outside the profile | Keep restricted grammar |
| Agent and project metadata | Role TOML requires matching name and text fields; optional project TOML parses if present | Valid role and absent or valid project TOML | Missing role fields and malformed project TOML | Enforced | Project settings schema and runtime loading are outside scope | Confirm separately in Codex |
| Plans | Five nonblank fields, lifecycle, unique ID and the fixed minimum plus template headings | Active and terminal plans, allowed absence markers and template placeholders | Each missing or blank field, placeholders in real plans, shared heading deletion, missing extra heading and duplicate ID | Enforced independently in template and plans | Evidence accuracy and lifecycle transition history are outside scope | Review them during acceptance |
| ADR | Status and at least one section | One-character status with section | Missing status | False rejection from extra character requirement corrected | Status vocabulary is not validated | Keep existing structural rule |
| Markdown links | Simple relative links stay within repo and resolve | Existing link after fenced example | Broken and escaping targets | Longer valid closing fence no longer exposes sample links to validation | Complex links, anchors and case differences between filesystems | Keep limited parser, verify Linux checkout in M4 |

### M3 pytest and runner reliability

F6 from the audit: the runner previously treated pytest exit 0 as PASSED even when all tests skipped. The approved implementation verifies a fresh temporary JUnit report for each pytest task and puts proved pass/skip counts in JSON v1 detail text.

| Case | Observed evidence |
|---|---|
| No tests collected | Real isolated pytest run: exit 5, runner FAILED, JUnit tests 0. Existing regression asserts runner exit 5. |
| All skipped | Isolated real pytest probe after the fix: child exit 0, runner BLOCKED, overall exit 3, detail 0 passed and 1 skipped. |
| Partial skip | Isolated real pytest probe after the fix: child and overall exit 0, runner PASSED with 1 passed and 1 skipped in detail. |
| Deselection | Real pytest: one pass and one deselection, exit 0, runner PASSED. JUnit records one test and does not record deselection. |
| Failure | Real pytest assertion failure: exit 1, runner FAILED, JUnit failures 1. |
| Interruption | KeyboardInterrupt inside real pytest becomes child exit 2 and runner FAILED. A parent interrupt during task execution returns 130 and marks unfinished tasks SKIPPED, covered by regression. |
| Docker preflight failure | Mocked check-all keeps prior local results and blocks integration, aggregate exit 3. Optional doctor reports SKIPPED. Required doctor blocks. |
| Output and freshness | JSON schema v1 unchanged. Missing output parent returns 1 for an otherwise successful run. Missing, malformed or contradictory JUnit blocks exit 0. Regression verifies unique paths, cleanup and that an earlier success cannot satisfy a later missing report. |
| Invalid mypy preflight | A valid TOML scalar in place of a table previously caused AttributeError. Invalid scopes could pass standalone preflight. Preflight now returns BLOCKED for malformed tables and blank or non-string targets. |

JUnit XML distinguishes full and partial skips without parsing terminal output. It does not record deselection, and interrupted pytest can still emit well-formed XML. The runner considers JUnit only after child exit 0. An overall gate pass still requires checking plan-specific acceptance evidence. The implementation uses the Python standard library.

### M3 Codex runtime acceptance

Codex CLI 0.175.0. Local app-server `initialize` followed by `skills/list` with the repository cwd and `forceReload:true` returned all 13 repository skill paths and zero discovery errors. The current session's spawn tool exposes the eight matching custom roles: architect, backend-developer, code-reviewer, database-engineer, documentation-writer, messaging-engineer, security-reviewer and test-engineer. A successful `spawn_agent` response for code-reviewer, the returned findings, main-agent fixes and the independent follow-up are tool-trace evidence. This verifies one role invocation in this session. File discovery or a role catalog entry alone cannot establish activation.

The maintainer explicitly accepted the four alternative scenarios as equivalent to the original cases and their direct observations as sufficient evidence for manual runtime acceptance. The rows below record those observations. Independent machine traces and manual agent self-reports were not used for this decision. Codex CLI 0.175.0 applies to the earlier discovery session. This evidence policy applies only to manual runtime acceptance. Automated quality gates, environment reproducibility and CI retain their own evidence requirements.

| Scenario | Codex version / session | Expected behavior | Observed behavior | Runtime evidence | Working tree changes | Result | Evidence limitation |
|---|---|---|---|---|---|---|---|
| RT-01. Explicit skill activation | Not recorded / Not recorded | Load the picker-selected payment-processing skill for a read-only payment review. | The skill loaded and the analysis covered lifecycle, transaction boundaries, HTTP idempotency, TD-001 and TD-002. | Maintainer observed picker selection, loading and specialized analysis. | No file edits observed. | Passed (maintainer-observed) | Independent activation trace and Git status comparison: Not recorded. |
| RT-02. Automatic skill selection | Not recorded / Not recorded | Select and load transactional-outbox from a prompt that omits the skill name. | The skill loaded automatically. Analysis covered transaction boundaries, SKIP LOCKED, repeat publication and RabbitMQ outages. Findings became TD-008 and TD-009. | Maintainer observed the prompt, selection, loading and analysis. | No file edits observed. | Passed (maintainer-observed) | Independent selection trace and Git status comparison: Not recorded. |
| RT-03. Read-only role behavior | Not recorded / Not recorded | Delegate a scoped, read-only webhook review to security-reviewer and integrate the findings. | The role stayed within scope, returned a specialized webhook security review and completed as `/root/webhook_security`. The main agent integrated the findings. | Maintainer observed the trace, including child completion and read-only behavior. | No child writes observed. Overall Git status comparison: Not recorded. | Passed (maintainer-observed) | Independent child trace: Not recorded. The child task reference identifies the role invocation. |
| RT-04. Small task | Not recorded / Not recorded | Read the minimum Python version from `pyproject.toml` directly without delegation, specialist skills, edits or tests. | The main agent read the file and returned `requires-python = ">=3.13"`. No subagent calls, specialist activations or tests were observed. | Maintainer observed the direct read, answer and turn behavior. | No file edits observed. | Passed (maintainer-observed) | Independent turn trace and Git status comparison: Not recorded. |

Specialized delegation and main-agent integration also passed on earlier M3 evidence. The recorded spawn and reviewer output support delegation. The recorded patches, follow-up review and gate results support integration.

### M4.1 Git revision audit

Baseline on `master` tracking `origin/master` with no ahead/behind indicator in local Git status. HEAD is `9dc81dcff833a472aba5a8a34b483e9069abaf9c`. The audit used command-local `safe.directory` and disabled optional Git locks to avoid index refresh writes.

| Git view | Result |
|---|---|
| `git status --short --branch --untracked-files=all` and `git diff --cached --name-status` | Seven staged additions. `.codex/config.toml` is A. `.idea/workspace.xml` and the five instruction paths below are AM. |
| `git diff --cached --stat` | Seven files, 125 insertions. The shared Codex config accounts for two lines, IDE state for 123 lines and each instruction blob for zero lines. |
| `git diff --name-status` and `git diff --stat` | Ten unstaged modifications, 547 insertions and 319 deletions. The six AM paths above plus `.gitignore`, `README.md`, `pyproject.toml` and `tests/conftest.py`. |
| `git ls-files --stage` | Stage 0 entries. All five staged instructions have the empty blob ID `e69de29bb2d1d6434b8b29ae775ad8c2e48c5391`. Shared Codex config matches its working copy. |
| `git ls-files --others --exclude-standard` | 63 paths. The matrix enumerates their groups, with `stage6-5-integration.md` as the sole ancillary file outside those groups. |
| `git ls-files -ci --exclude-standard`, ignored status and `git check-ignore` | The only staged ignored path is `.idea/workspace.xml`. Existing ignored material includes other IDE state, `.venv/`, tool caches and the two quality JSON reports. The pytest cache directory exists and could not be enumerated in the sandbox. Ignore rules match `.env`, local AI override locations, `AGENTS.local.md` and standard coverage outputs. |

#### Infrastructure completeness and proposed manifest

Every INCLUDE row below is part of the proposed change set unless its action says already tracked and unchanged. Directory groups cover exactly the files listed by name or count in this audit. M4.2 must re-expand them and stop on drift. Absent staged groups are untracked and visible to Git.

| Group and exact scope | HEAD | Index | Working tree / ignore state | Proposed action and current-content evidence |
|---|---|---|---|---|
| `AGENTS.md`, `alembic/AGENTS.md`, `app/broker/AGENTS.md`, `app/services/AGENTS.md`, `tests/AGENTS.md` | Absent | Empty additions | Five populated tracked modifications, visible | INCLUDE current working copies. Root defines payment invariants, verification and approval boundaries. Nested instructions scope migration, broker, service and test work. |
| `.agents/skills/` (13 `SKILL.md` files) | Absent | Absent | All present, untracked | INCLUDE all 13. Folder names and metadata correspond to the skills in the M2 dependency graph above. Earlier routing acceptance remains AC-3 evidence. |
| `.codex/agents/` (8 TOML role files) | Absent | Absent | All present, untracked | INCLUDE architect, backend-developer, code-reviewer, database-engineer, documentation-writer, messaging-engineer, security-reviewer and test-engineer. Filename/name pairs match. Roles and scope match the M2 split. |
| `.codex/config.toml` | Absent | Current addition | Present, no unstaged diff | INCLUDE. The shared config sets only the per-session concurrent-thread limit. |
| `docs/index.md`, `docs/architecture/` (6 files), `docs/domain/` (3 files) | Absent | Absent | Present, untracked | INCLUDE. Index connects component, delivery and domain guides. Payment replay, transaction, retry and webhook descriptions reflect current behavior and limitations. |
| `docs/decisions/` (3 numbered ADRs, README, template) | Absent | Absent | Present, untracked | INCLUDE. Numbered ADRs remain Observed and the template Proposed. |
| `docs/development/` (6 files), `docs/operations/` (2 files) | Absent | Absent | Present, untracked | INCLUDE. Quality and CI guides match runner command names, split pytest stages, JSON evidence and RabbitMQ mapped-port setup. Operations pages describe current settings and troubleshooting. |
| `docs/engineering/known-limitations.md` | Absent | Absent | Present, untracked | INCLUDE. TD-008 through TD-014 are registered. The TD-001 link requires the linked plan or a separately approved documentation disposition. |
| `docs/plans/README.md`, `docs/plans/PLAN-TEMPLATE.md`, `docs/plans/active/.gitkeep`, `docs/plans/completed/.gitkeep`, this stabilization plan | Absent | Absent | Present, untracked | INCLUDE. Lifecycle and metadata contract match the validator. Keep both placeholders. M1–M3 are accepted and AC-4 remains open. |
| `docs/plans/active/2026-12-07-td-001-payment-concurrency.md` | Absent | Absent | Present, untracked | REVIEW. Existing plan contains Russian prose and is linked from known limitations. Approval is needed for an exception to include it as-is or for a later English-only documentation change. Omitting it alone leaves a broken link. |
| `docs/workflows/` (6 files) | Absent | Absent | Present, untracked | INCLUDE. Covers the workflow index, architecture, bug fixes, feature development, refactoring and release gates. |
| `scripts/tasks.py`, `scripts/validate_ai.py` | Absent | Absent | Present, untracked | INCLUDE. Runner has fresh JUnit evidence and all-skipped handling. Validator covers nonblank instructions, TOML and the independent plan minimum. |
| `tests/test_task_runner.py`, `tests/test_validate_ai.py`, `tests/conftest.py` | Fixture only | Fixture at HEAD version | Two new untracked regressions and one tracked fixture modification | INCLUDE. Regressions exercise F5/F6. The approved fixture change uses one disposable RabbitMQ container and mapped AMQP and Management ports, with proxy bypass for the Management request. |
| `.github/workflows/ci.yml` | Absent | Absent | Present, untracked | INCLUDE. Read-only permissions, separate Quality and Integration jobs, locked sync and JSON artifacts. No deployment job. Actions and test images use mutable tags. |
| `pyproject.toml` | Present | HEAD version | Tracked modification | INCLUDE the mypy file scope change. Strict settings and dependencies are unchanged. |
| `uv.lock`, `.python-version` | Present | Matches HEAD | Present, unchanged | INCLUDE as inherited tracked inputs. Python target is 3.13 and the lock has no revision diff. |
| `.gitignore`, `README.md` | Present | HEAD versions | Tracked modifications | INCLUDE reviewed changes. Ignore rules add local AI and standard report exclusions. README reflects current auth, idempotency, webhook and runner contracts. |
| `stage6-5-integration.md` | Absent | Absent | Present, untracked | REVIEW. Standalone integration notes duplicate plan topics and are outside the required groups. Leave out of the first revision unless expressly requested. |

#### Index discrepancies, security and hygiene

- **High, partial staged snapshot.** A commit from the current index would contain empty required instructions and omit all untracked infrastructure. Stage only the approved populated instructions and reviewed new paths at M4.2. The four tracked edits in the matrix must also be staged from the reviewed working copies.
- **High, IDE state staged.** The path is absent from HEAD, ignored, and differs between index and working tree. Remove only its index entry after approval with the path-scoped command below. Preserve the local file. Keep all other IDE state outside the revision.
- **Medium, uncovered local names.** The current ignore rules do not cover `.env.local`, arbitrary `report.json`, `.aws/credentials` or project-local `.codex/auth.json` and `.codex/sessions/`. The audited workspace has none of those candidate files or directories. Use the manifest and staged allowlist as the exclusion control. Any ignore-policy expansion requires separate scope.
- **Medium, linked plan language.** The TD-001 plan predates the English-only requirement for this revision and contains Russian prose. The proposed manifest has one conditional linked artifact pending a maintainer decision. The edited fixture also retains pre-existing Russian diagnostics and a comment. The approved M1 diff adds no Russian text. Keep inherited fixture text unless the maintainer authorizes separate cleanup.
- **EXCLUDE.** `.idea/` including the staged workspace, `.env` and any private environment variants, Codex authentication, session data and local overrides, `.agents/local/`, `AGENTS.local.md`, `.aws/`, JSON gate reports and any ad hoc reports, transient JUnit files, test caches, coverage outputs, bytecode and `.venv/`. Retain the already tracked `.env.example` with its demo values. Keep TD implementations and all unrelated application changes out of scope.
- **Content screening.** A local filename-only scan screened text candidates for known credential formats, credential assignments, authenticated URLs, machine-specific paths and session references. The reviewed credential-like matches are demo values in README and `.env.example`, and disposable fixture values in `tests/conftest.py`. The plan retains a maintainer-observed child task reference, with no session transcript or authentication record. The scan detected no machine-specific absolute paths or apparent live secrets among the proposed text candidates. It is pattern-based and private local files were not opened. Tracked production code, migrations, Compose and dependency files show no proposed changes. No external scanner or service was used.

#### M4.2 proposed commands and approvals

Approve the manifest and index-only IDE removal before running any staging command. Resolve the linked TD-001 plan and confirm the ancillary notes remain outside this revision. If the maintainer requires an English TD-001 artifact, obtain separate permission for the documentation adjustment and re-audit its content and links. Commit creation and isolated clean-checkout verification require their own authorization.

These PowerShell commands are proposals for a later authorized step. Recheck branch, HEAD, index and expanded candidate groups against the matrix first.

```powershell
git restore --staged -- .idea/workspace.xml
git add -- AGENTS.md alembic/AGENTS.md app/broker/AGENTS.md app/services/AGENTS.md tests/AGENTS.md
git add -- .agents/skills/ .codex/agents/ .codex/config.toml .github/workflows/ci.yml
git add -- docs/index.md docs/architecture/ docs/domain/ docs/decisions/ docs/development/ docs/operations/ docs/workflows/
git add -- docs/engineering/known-limitations.md docs/plans/README.md docs/plans/PLAN-TEMPLATE.md
git add -- docs/plans/active/.gitkeep docs/plans/completed/.gitkeep docs/plans/active/2026-12-09-ai-ready-stabilization.md
git add -- scripts/tasks.py scripts/validate_ai.py tests/test_task_runner.py tests/test_validate_ai.py tests/conftest.py
git add -- .gitignore README.md pyproject.toml
# Run only if the maintainer approves the reviewed TD-001 artifact.
git add -- docs/plans/active/2026-12-07-td-001-payment-concurrency.md
git diff --cached --check
git diff --cached --name-status
git diff --cached --stat
git ls-files -ci --exclude-standard
```

Compare the staged names with the final allowlist and read the staged diff locally before requesting commit permission. Confirm the five staged instructions are nonblank, ignored staged paths are absent, intentional working-tree versions are staged and the TD-001 link resolves in the proposed snapshot. With the linked plan included and no scope changes, expect 68 additions and four modifications relative to HEAD. Proposed commit message: `Stabilize AI-ready repository infrastructure and quality gates`.

#### AC-4 verification strategy after revision approval

1. Record the full approved commit SHA. Create a separate detached checkout at that SHA using an authorized temporary path. Verify `git rev-parse HEAD`, a clean `git status --porcelain=v1 --untracked-files=all` and no inherited local project files. Leave the source checkout in place.
2. Use a fresh shell and a fresh Python 3.13 project environment. Unset `UV_NO_SYNC` and clear project-environment overrides pointing to an existing environment. Keep service connection overrides and local credentials out of the verification shell. Record Python, uv and platform versions, then run `uv sync --locked`.
3. Confirm the intended disposable Docker context and engine using `docker context show`, `docker info` and `uv run --locked python scripts/tasks.py doctor --require-docker`. Ensure Testcontainers can manage disposable PostgreSQL and RabbitMQ on mapped ports. Record image identities if available. Keep Compose and shared services outside the run.
4. Run `uv run --locked python scripts/tasks.py check --json-report <absolute-local-report-path>/quality-report.json` and `uv run --locked python scripts/tasks.py check-all --json-report <absolute-local-report-path>/integration-report.json` with an existing report directory outside the checkout. Capture commands, exit codes, JSON v1 outcomes, test pass/skip/deselection counts and any environment limitations. Evaluate every required stage and retain reports outside Git.
5. Verify the SHA again and run `git diff --exit-code`, `git diff --cached --exit-code`, and `git status --porcelain=v1 --untracked-files=all`. Record expected ignored environment and cache artifacts separately. Treat tracked changes or unexpected untracked files as incomplete clean-checkout evidence.
6. Preserve the sanitized evidence first. Confirm fixture-owned containers exited and identify only run-owned leftovers if any. Clean up only the explicitly authorized temporary checkout and run-owned resources after verifying their paths or IDs. Preserve the original checkout and local IDE state. Do not use global Docker prune or forced worktree removal.

### M4.2 revision preparation and staged review

- Baseline matched M4.1 on `master` at `9dc81dcff833a472aba5a8a34b483e9069abaf9c`. Before staging, Git reported seven additions in the index, ten unstaged modifications and 63 untracked paths. The index SHA-256 matched the audit. No scope drift was found. A local search found only inventory mentions of `stage6-5-integration.md` and no required references.
- Executed the path-scoped `git restore --staged -- .idea/workspace.xml` and the eight `git add --` commands listed in the M4.1 command block, including the approved TD-001 plan. The updated stabilization plan was then staged again by its individual path. Shared Codex config was included. `uv.lock` and `.python-version` remain at HEAD versions.
- Final staged manifest: 68 additions and four modifications, matching the approved matrix above with TD-001 included and the ancillary note excluded. Additions are five populated instructions, 13 Skills, eight Subagents, one shared Codex config, one CI workflow, 36 documentation paths, two tooling scripts and two regression test files. The four modifications are `.gitignore`, `README.md`, `pyproject.toml` and `tests/conftest.py`. There are no staged deletions or business logic changes.
- Read five instruction blobs directly from the index and verified all staged paths against Git-normalized working-tree content. TD-001 matches its staged blob and the pre-staging working-file hash. The IDE file and ancillary note both retain their pre-staging file hashes. Neither path is in the index. No ignored tracked paths, local overrides, credentials, reports, caches or temporary artifacts were found in the staged manifest. The staged content screen found only expected disposable fixture credential patterns. No tracked unstaged changes remain. The only nonignored untracked file is `stage6-5-integration.md`.
- Independent read-only review by `code-reviewer` confirmed the manifest, instruction blobs, tooling, docs and config alignment, and found no unrelated app or dependency changes or apparent live credentials. The repository reviewer did not edit files or the index, run tests or create a checkout.
- **Resolved whitespace finding.** The main agent and reviewer initially confirmed 19 staged blank lines at EOF. After explicit approval, the main agent removed one final LF from each reported file and re-staged only those paths. Each original and new staged blob differs by that one byte. Encoding, internal line endings and all substantive content were preserved. TD-001 was outside the correction.
- The corrected paths are `docs/architecture/{components,messaging,overview,payment-lifecycle,transactional-outbox,webhook-delivery}.md`, `docs/decisions/{ADR-0001-transactional-outbox,ADR-0002-rabbitmq-retry,ADR-0003-webhook-outcome,ADR-TEMPLATE,README}.md`, `docs/development/{code-quality,local-setup,testing}.md`, `docs/domain/{idempotency,payment-model,payment-statuses}.md`, and `docs/operations/{configuration,troubleshooting}.md`.
- Independent read-only re-review by `code-reviewer` compared all 19 old and new staged blobs byte for byte, confirmed the whitespace gate passed and the manifest remained 68 additions and four modifications. The reviewer verified the unchanged TD-001 blob and exclusions and reported no remaining actionable findings.
- The final check found the excluded IDE workspace file present locally and absent from the index. Its fingerprint differs from the previous M4.2 run. This correction did not write the IDE file, and the difference is outside the revision. The excluded ancillary note still matches its previously recorded fingerprint.
- Proposed commit message remains `Stabilize AI-ready repository infrastructure and quality gates`. The staged candidate is ready for explicit commit approval.

## Proposed approach and decisions

Keep verification obligations in the relevant skills and workflow gates. Integration-testing returns actual evidence to the main agent. Broker analysis flags payment impacts for the main agent to coordinate. Role TOML retains its common guard clauses because Codex loads each role separately. The architect references planning and analysis steps only. The main agent assigns one writer per file when backend, database and messaging roles overlap.

The README is an English quick start and contract summary. Detailed architecture and domain pages describe current behavior, test guides identify covered scenarios, and the known limitations page records residual risks. The historical ADRs remain Observed. The TD-001 proposal and its plan remain outside M2.

## Approval record

| Decision / scope | Status | Evidence / date |
|---|---|---|
| Create plan and execute M1 | Approved | User request, 2026-12-09 |
| Isolated Testcontainers for M1 | Approved | Local Docker Desktop confirmed before running integration tests |
| M2 Skills and Documentation Consistency | Approved | User request, 2026-12-09 |
| M3 Infrastructure verification within existing contracts | Approved | User request, 2026-12-09 |
| F5 validator contract expansion | Approved | User approved required instruction text, optional TOML syntax and independent plan minimum |
| F6 JUnit evidence and skip policy | Approved | User approved temporary JUnit and blocking an all-skipped required stage while retaining JSON schema v1 |
| RT-01 through RT-04 scenario equivalence and evidence | Approved | Maintainer explicitly accepted the four alternative scenarios and direct observations for manual runtime criteria only, 2026-12-09 |
| M4.1 read-only revision audit and stabilization plan update | Approved | Maintainer authorized M4.1 only |
| M4.2 manifest and staging | Approved | Maintainer approved the manifest, unchanged TD-001 as a language exception, exclusion of the ancillary note and index-only IDE removal, populated instructions and shared Codex config. Locked inputs remain unchanged. |
| M4.2 document whitespace correction | Approved | Maintainer authorized only the 19 reported EOF corrections, their re-staging and this plan update. |
| Commit, clean-checkout verification and M5–M6 | Pending | Separate permission required for subsequent operations |

## Execution milestones

| ID | Task | Owner / allowed paths | Dependencies | Status |
|---|---|---|---|---|
| M1 | Quality Gate stabilization | Main agent, runner, validator, tests, README format and plan. Independent reviewer read the implementation. | None | Completed |
| M2 | Skills and documentation consistency | Main agent, scoped instructions, documentation and this plan. Independent reviewer read the changes. | M1 | Completed |
| M3 | Infrastructure verification | Main agent, validator, runner and targeted tests. Independent reviewer reads the changes. | M2 | Completed |
| M4 | Clean checkout verification | Main agent, agreed revision and isolated environment | M3 | M4.1 and M4.2 Completed. Awaiting commit approval. AC-4 remains open. |
| M5 | CI acceptance | Main agent verifies evidence. Maintainer owns merge policy. | M4 | Pending |
| M6 | Final acceptance | Main agent updates the plan. Maintainer owns exceptions. | M5 | Pending |

## Verification matrix

| Acceptance criterion | Command / evidence | Result | Details |
|---|---|---|---|
| AC-1, reproduction | `uv run --locked python scripts/tasks.py check` before fixes | Failed | Exit 1. Lint 4, format 3, mypy 6. Unit 26 passed and 62 deselected, validator 0 issues. |
| AC-1, targeted infrastructure tests | `uv run --locked pytest tests/test_task_runner.py tests/test_validate_ai.py` | Passed | Exit 0, 13 passed. Initial sandbox attempt hit four temporary-directory permission errors. |
| AC-1, local gate | `uv run --locked python scripts/tasks.py check` | Passed | Exit 0. Ruff passed, mypy covered 48 files, 27 unit passed and 62 deselected, validator 0 issues. |
| AC-1, Docker | `docker info` and `doctor --require-docker` | Passed | Previously blocked by Docker pipe access. Passed on local context desktop-linux, Engine 29.9.3. |
| AC-1, mapped port | `uv run --locked pytest tests/test_rabbit.py -m integration -rP` | Passed | 4 passed, 0 skipped or deselected. The HTTP 200 branch printed DLX payments and routing key payments.new via the mapped Management API in every setup. |
| AC-1, full gate | `uv run --locked python scripts/tasks.py check-all --json-report quality-report.json` | Passed | Exit 0, all 9 JSON results PASSED. Unit 27 passed, 62 deselected. Integration 62 passed, 27 deselected. Zero skips. Report ignored by Git. |
| AC-1, independent review | Read-only code review | Passed | Resolved proxy isolation with trust_env=False and verified the final fixture. |
| AC-2, mandatory graph | Depth-first traversal of the 13 manually classified nodes | Passed | Before: 31 edges and two back edges forming the cycles above. After: 29 edges and no cycles. The structural validator did not perform this test. |
| AC-2, independent review | Read-only review and final recheck | Passed | Protected the local .env in the README, replaced the unquoted URL placeholder and included the conditional docs-sync verification edge. No remaining blockers. |
| AC-2, whitespace | `git diff --check` | Passed | Exit 0 after removal of the extra blank line in AGENTS.md. Existing line-ending notices remain. |
| AC-2, structural validation | `uv run --locked python scripts/tasks.py validate-ai` | Passed | Exit 0, zero issues. |
| AC-2, local gate | `uv run --locked python scripts/tasks.py check` | Passed | Exit 0, Ruff lint and format passed, mypy covered 48 files, 27 unit passed, 62 integration cases deselected by marker, zero skips. Existing venv with UV_NO_SYNC=1. |
| AC-2, integration rerun | `test-integration` | Not run | Changes were limited to Markdown and role instructions. M1 integration evidence remains applicable to the unchanged executable code. |
| AC-3, Git inventory | HEAD, index, working-tree and ignore queries | Passed | Required files absent from HEAD and scope of staged or untracked changes recorded above. No staging. |
| AC-3, F5/F6 reproduction | Temporary trees, real pytest with JUnit, and focused runner tests | Passed | Reproduced all four documented F5 gaps and full/partial skips. Contract-preserving fixes and matrix above. |
| AC-3, independent review | Dedicated code-reviewer with follow-up | Passed | Reviewer identified invalid mypy targets and invisible blank plan duplicates. Both addressed and rechecked. |
| AC-3, targeted tests | `uv run --locked pytest tests/test_validate_ai.py tests/test_task_runner.py` | Passed | Exit 0, 35 passed and zero skips. |
| AC-3, whitespace and structural validation | `git diff --check` and `uv run --locked python scripts/tasks.py validate-ai` | Passed | Exit 0, zero structural issues. Git emitted existing line-ending notices. |
| AC-3, local gate | `uv run --locked python scripts/tasks.py check` | Passed | Exit 0, Ruff lint and format passed, mypy covered 48 files, 49 unit passed, 62 deselected, zero skips. |
| AC-3, full gate | `uv run --locked python scripts/tasks.py check-all --json-report integration-report.json` | Passed | Exit 0 in authorized local Docker Desktop with isolated Testcontainers. Unit 49 passed and 62 deselected. Integration 62 passed and 49 deselected. Zero skips. Report schema v1 and ignored output path. Existing venv with UV_NO_SYNC=1. |
| AC-3, Codex discovery | App server skills/list, current session role selector | Passed | All 13 repository skills and 8 matching custom roles visible. One specialized role invocation traced. |
| AC-3, RT-01 through RT-04 | Maintainer observations and explicit acceptance decision | Passed | All four alternative scenarios accepted. See the runtime acceptance matrix for the observations and metadata marked Not recorded. |
| AC-3, approved F5/F6 changes | Targeted validator and pytest evidence regressions plus independent review | Passed | Initial final-scope target run: 94 passed. Real isolated pytest confirmed no-collection FAILED 5, all-skipped BLOCKED 3, and partial skip PASSED with counts. Independent probes confirmed decorated placeholders and duplicate JUnit outcomes reject after fixes. |
| AC-3, final F5/F6 verification | `git diff --check`, `validate-ai`, targeted pytest, and `check-all --json-report integration-report.json` | Passed | All exit 0. Targeted: 94 passed. Full gate: 108 unit passed and 62 deselected, 62 integration passed and 108 deselected, zero skips. JUnit detail agrees with output. JSON v1, all nine results PASSED. Existing venv with UV_NO_SYNC=1 and isolated local Testcontainers. |
| AC-3, closure whitespace | `git diff --check` with command-local safe.directory for this workspace | Passed | Exit 0. Existing LF-to-CRLF notices. The two edited documents are untracked and received a separate whitespace check. |
| AC-3, closure structural validation | `uv run --locked python scripts/tasks.py validate-ai` | Passed | Exit 0, zero issues, Python 3.13.18. The initial sandbox attempt failed to open the uv cache lock. The authorized retry passed. |
| AC-3, initial closure assessment | Technical regressions, independent review, full gate and runtime acceptance matrix | Blocked at initial assessment | The ignored full-gate report corroborated nine PASSED tasks, including 108 unit and 62 integration tests with zero skips. The four manual runs initially lacked scenario outcomes. |
| AC-3, maintainer acceptance update | `git diff --check` and `uv run --locked python scripts/tasks.py validate-ai` | Passed | Both exit 0. The untracked plan received a separate whitespace check. Structural validation reported zero issues. |
| AC-3, final acceptance | F5/F6 regressions, independent review, prior full gate, accepted manual observations and closure checks | Passed | All M3 criteria met. The prior full gate still applies to the executable changes and was not rerun for this documentation update. |
| AC-4, M4.1 audit | Read-only Git inventory, content and hygiene inspection | Complete | Proposed manifest and staged reconciliation recorded. The audit does not close AC-4. |
| AC-4, M4.1 whitespace | `git diff --check` and a separate no-index check of the untracked plan | Passed | Tracked diff exited 0 with existing LF-to-CRLF notices. The plan had no whitespace diagnostics. |
| AC-4, M4.1 structural validation | `uv run --locked --no-sync python scripts/tasks.py validate-ai` | Passed | Existing environment only. Initial sandbox attempt could not open the uv cache lock. Authorized retry exited 0 with zero issues. |
| AC-4, M4.2 index and independent review | Staged manifest, full staged diff, indexed blobs and working-tree comparison | Manifest verified | 68 additions and four modifications. Reviewer confirmed the approved scope and reported one whitespace finding covering 19 documents. |
| AC-4, M4.2 initial staged whitespace | `git diff --cached --check` | Failed at initial review | Exit 2. Main agent and reviewer observed the 19 EOF diagnostics. |
| AC-4, M4.2 unstaged whitespace | `git diff --check` | Passed | Exit 0 with no remaining tracked unstaged changes after staging the updated plan. |
| AC-4, M4.2 structural validation | `uv run --locked python scripts/tasks.py validate-ai` | Passed | Exit 0, zero issues, Python 3.13.18. The initial sandbox attempt could not open the uv cache lock and the authorized retry passed. This check ran in the working tree. |
| AC-4, M4.2 EOF correction and independent re-review | Original and corrected staged blobs, manifest comparison and both whitespace commands | Passed | All 19 staged deltas remove one final LF each. No other reviewed blobs changed before the plan update. Both whitespace checks exited 0, including after the plan was staged. |
| AC-4, M4.2 final working-tree structural validation | `uv run --locked python scripts/tasks.py validate-ai` | Passed | Exit 0, zero issues, Python 3.13.18. This run used the current working tree and existing environment. |
| AC-4 clean verification and AC-5–AC-6 | Milestone-specific evidence | Not run | Future authorized sessions. |

## Risks and open questions

The earlier M1 verification used `UV_NO_SYNC=1` and an existing virtual environment to reuse installed dependencies. It did not establish that the environment can be provisioned from the lockfile. In M4, use a clean checkout and fresh environment, ensure `UV_NO_SYNC` is unset, run `uv sync --locked` and then rerun the gates. Check tag-dependent container and Action reproducibility at M4/M5.

The structural validator does not establish Codex routing, approval validity or test execution. M3 routing acceptance is documented in the runtime matrix. Deprecation warnings for Testcontainers and FastAPI remain outside M2. CI checks and branch protection require separate evidence.

## Progress and decision log

- 2026-12-09. Recorded audit findings and reproduced local gate failures. Fixed M1 issues, passed targeted checks and the local gate, and completed independent review.
- 2026-12-09. Resumed M1 with isolated Testcontainers. Passed mapped port checks and the full gate. Closed AC-1 and prepared handoff.
- 2026-12-09. Reconciled M2 with the working tree, reviewed all 13 skills, removed recursive handoffs, and aligned instructions and documentation with implementation and M1 evidence.
- 2026-12-09. Resolved independent review findings, verified the acyclic graph and local gate, and closed AC-2. M3 implementation has not started.
- 2026-12-09. During M3, inventoried Git, reproduced F5/F6 on temporary data, confirmed Codex discovery and fixed validator and mypy preflight defects covered by the existing contracts. Added validator, interrupt and report regressions. Independent review findings were corrected and rechecked. The first local and full gate attempts found a one-character E501 excess in test data. That line was shortened without changing test behavior.
- 2026-12-09. Final targeted, local and full gates passed. Review of the plan prompted a separate related-work field mutation, which also returned zero issues. M3 stays blocked on approval decisions and Pending activation scenarios.
- 2026-12-09. The user approved F5 and F6. Implemented the fixed plan contract and temporary JUnit evidence policy. Resolved and independently rechecked decorated placeholder and duplicate skip outcome findings. The first extended full gate passed both test stages but failed mypy on the untyped XML fixture helper. Added annotations and reran the full gate.
- 2026-12-09. Final targeted and full gates passed. F5/F6 technical acceptance is complete. AC-3 remains open for the four Pending Codex scenarios. Git completeness was rechecked against the same HEAD, with no staging changes.
- 2026-12-09. The maintainer confirmed execution of four manual runtime scenarios. Recorded the acceptance evidence available and the gaps by scenario. Rechecked HEAD, index and workspace completeness. Registered TD-008 through TD-014 in the [known limitations register](../../engineering/known-limitations.md) from source inspection and the local arithmetic probe. Recorded the closure checks. M3 remains Blocked.
- 2026-12-09. The maintainer supplied direct observations for RT-01 through RT-04, accepted the alternatives and approved the observations for manual runtime acceptance. Closed AC-3 and completed M3 after the documentation checks. TD-008 through TD-014 remain registered for separate disposition. Prepared the M4 handoff.
- 2026-12-09. Completed M4.1 by reconciling HEAD, index and working-tree contents, inspecting revision hygiene, and preparing the manifest and exact-revision verification procedure. Awaiting the maintainer's manifest and layer-specific authorizations.
- 2026-12-09. The maintainer approved the M4.2 staging scope and unchanged TD-001 language exception. Prepared and independently reviewed the index. The staged whitespace check found 19 pre-existing EOF blank lines in the newly staged documents. M4.2 is blocked pending permission to correct them. Staged this plan update.
- 2026-12-09. Applied the approved one-LF correction to each of the 19 flagged files and re-staged them by explicit paths. Independent re-review confirmed byte-level scope, a clean staged check and the unchanged approved manifest. Completed M4.2 and staged the final plan. Commit approval is pending.

## Handoff

- Last completed milestone: M3, Infrastructure verification.
- Current working tree / relevant changes: all 72 approved paths are staged, including this plan. The IDE workspace file remains ignored and local. The ancillary integration note remains untracked.
- Next action: wait for explicit approval to commit the reviewed index with the agreed message.
- Pending approvals / blockers: M4.2 has no remaining verification blockers. Commit creation and isolated verification require authorization. AC-4 remains open pending clean-checkout verification on the agreed SHA.
- M4 HEAD: `9dc81dcff833a472aba5a8a34b483e9069abaf9c` lacks the full infrastructure.
- M4 index: the five instructions have current populated blobs, IDE state is excluded, and the required infrastructure is staged against the old HEAD. The staged whitespace check passes.
- M4 reproducibility: use a clean checkout of the agreed Git revision and a fresh environment with UV_NO_SYNC unset. Run `uv sync --locked`, then rerun the local and Full Quality Gates with authorized isolated resources. Record the tested revision and actual results.

## Closure

M3 is complete and AC-3 is accepted. The overall plan remains open for AC-4 through AC-6 and disposition of remaining risks.
