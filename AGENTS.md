# AGENTS.md

## Project and context

Async payment processing service using Python 3.13+, FastAPI, Pydantic,
SQLAlchemy async, PostgreSQL, RabbitMQ, FastStream, Alembic and uv.
The gateway is an emulator, not a real payment provider.
Read relevant sections of README.md and inspect implementation and tests.
Use pyproject.toml and uv.lock for dependency and tooling requirements.
Read applicable nested AGENTS.md files before editing their directories.
For changes to `app/outbox_worker.py`, `app/consumer.py`, or messaging
contracts in `app/schemas/events.py`, also read `app/broker/AGENTS.md`.
For schema changes in `app/db/models.py`, also read `alembic/AGENTS.md`.

## Repository map

- `app/main.py`, `app/api/`: HTTP application and contracts.
- `app/services/`: payment creation, processing, gateway and webhook delivery.
- `app/repositories/`, `app/db/`: persistence, models and sessions.
- `app/outbox_worker.py`: outbox relay.
- `app/consumer.py`, `app/broker/`: consumer, topology and retry publication.
- `app/schemas/`, `app/core/`: contracts, settings and shared utilities.
- `alembic/`: migrations; `tests/`: tests; `scripts/`: demo utilities.



## Project documentation

Start with `docs/index.md` when architectural
or domain context is needed.

Load only documentation relevant to the task:

- `docs/architecture/`: components, data flows,
  transaction boundaries and delivery semantics.
- `docs/domain/`: business rules and contracts.
- `docs/decisions/`: architecture decision records.
- `docs/development/`: development and testing.
- `docs/operations/`: configuration and troubleshooting.
- `docs/engineering/known-limitations.md`: known risks.

Verify documentation against implementation and tests.
Report discrepancies instead of silently changing contracts.

Use `docs-sync` when changes affect documented behavior.

Do not treat proposed ADRs as accepted decisions.
Do not fix unrelated known limitations without approval.



## Skills

Repository-specific skills are located in `.agents/skills/`.

Use relevant skills for specialized implementation,
analysis and verification workflows.

Load only skills relevant to the requested task.
Follow applicable AGENTS.md instructions.

Skills do not grant additional permissions or
authorize architectural changes.

For analysis-only requests, do not modify files.


## Engineering rules

- Keep changes focused; preserve existing boundaries and public contracts.
- Follow Ruff and strict mypy configuration; use typed async interfaces.
- Do not block the event loop or share AsyncSession across concurrent tasks.
- Keep transaction boundaries explicit and use database constraints for integrity.
- Preserve Decimal monetary values, precision and validation behavior.
- Preserve API authentication and webhook signature compatibility.
- Never expose secrets or sensitive payment data in logs.

## Payment and messaging invariants

- Persist payment and outbox event atomically; keep API independent of RabbitMQ.
- Preserve unique idempotency keys and concurrent HTTP replay handling.
- Equivalent validated requests replay the original payment with current status
  (202). A different valid body under the same key returns 409 without a replay
  header or new writes. Preserve ADR-0007 unless explicitly changed.
- Preserve outbox polling with FOR UPDATE SKIP LOCKED and publication before
  marking events published. Account for duplicates after publication/commit failures.
- Preserve durable topology, persistent messages and retry/DLQ routing.
- Treat delivery as at-least-once; do not assume exactly-once processing.
- Keep outbox publication retries, payment retries and webhook retries distinct.
  Outbox publication currently has no explicit attempt limit.
- Preserve terminal payment outcomes and separate webhook delivery status.
- Sign the exact webhook request bytes; preserve HMAC-SHA256 compatibility.
- Preserve migration advisory locking and PostgreSQL enum/schema consistency.

## Known limitations (do not mistake for guarantees)

- The consumer's PENDING check does not prevent concurrent gateway calls.
- A crash after payment commit and before webhook delivery can leave the webhook
  pending; terminal payment redelivery currently skips processing.
- Webhook URL syntax validation alone is not SSRF protection.
- Do not silently redesign these behaviors. Report relevant risks and propose
  scoped fixes when the task touches them.

## Workflow and verification

Inspect relevant code and tests, identify affected contracts and failure paths,
and plan complex changes before implementation. Add regression tests where
appropriate. Review the diff and update README when behavior changes.


### Verification and quality gates

Use the repository task runner for standard checks.

Follow `docs/development/quality-gates.md` and use
`code-change-verification` to select and report evidence.

Use `check` for the local gate and `check-all` when full
verification is required and isolated Docker resources
are authorized.

Use `doctor` for environment diagnosis and `validate-ai`
for structural infrastructure checks.

Targeted commands remain valid.

Required failed, blocked or skipped checks are incomplete
verification.

Follow `docs/development/ci.md` for CI evidence.
Report the tested revision and actual job results.

Local success does not imply CI success.

Keep generated reports out of Git by default.

Do not change branch protection without explicit approval.



## Persistent plans and workflows

Use `docs/workflows/README.md` for orchestration and gates.

For complex or multi-session tasks, use `docs/plans/README.md`
and `docs/plans/PLAN-TEMPLATE.md` when plan-file edits are authorized.

Keep acceptance criteria, decisions, approvals, progress, actual checks
and the next action current.

On resume, reconcile the plan with Git and current implementation
before continuing.

The main agent owns plan updates and integration.

Plans do not grant approval or expand permissions.

Do not modify files for analysis-only requests.

## Approval and completion

Obtain explicit approval for breaking contracts, significant architecture changes,
new production dependencies, destructive migrations, production access, deletion
of persistent data, commits, pushes and deployment. Never revert unrelated user
changes or weaken tests to hide failures. Tool permissions still apply.

Report implemented changes, checks actually run and their results, assumptions,
remaining risks and blockers. Never claim unexecuted checks passed.


## Delegation

Use subagents only for independent work that benefits
from specialization.

Keep small tasks in the main agent.

Assign explicit scope, allowed file paths,
read-only or implementation mode,
expected output and acceptance criteria.

Use one writer per file and coordinate shared
test infrastructure.

Wait for implementation before independent review;
resolve findings and rerun affected checks.

The main agent owns integration and final verification.

Subagents must not delegate further or expand permissions.
