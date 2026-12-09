---
name: code-change-verification
description: Select and execute relevant lint, formatting, type, unit and integration checks for a code change in async_payment_gate; diagnose failures and report actual verification evidence.
---

# Code Change Verification

Follow applicable AGENTS.md. Do not edit code or tests during verification-only requests. Do not weaken checks or silently change dependencies.

## Workflow

1. Identify changed files, acceptance criteria and affected guarantees. Inspect pyproject.toml, uv.lock, root instructions and relevant test instructions. Check the working tree if Git is available.
2. Confirm Python/uv availability and isolated test configuration. Use `uv sync --locked` if dependency setup is needed and permitted. Do not update the lockfile. Verify Docker availability and test resource isolation before integration tests; do not expose credentials.
3. Run targeted tests first. Expand scope according to the matrix below. Use integration-testing for real PostgreSQL, RabbitMQ or concurrency guarantees.
4. Run relevant lint, formatting and type checks from the repository root. Use check-only formatting; do not auto-fix in verification-only mode.
5. Record each command, exit status, test counts when available and failure details. Distinguish product failures, environment blockers, skipped tests and pre-existing failures (only with evidence). Do not treat no tests collected as a pass.
6. Inspect final diff for unintended changes if Git is available. Report unverified guarantees and next steps; never claim an unexecuted check passed.

## Commands

Use the standard task runner commands documented in `docs/development/quality-gates.md`. Select `check` or `check-all` according to risk; use `doctor` for environment diagnosis and `validate-ai` for infrastructure changes. Inspect actual output and JSON evidence when requested. A local pass does not replace required integration evidence.

Targeted examples: `uv run pytest tests/test_unit.py`, `uv run pytest tests/test_payments_db.py -m integration`, `uv run pytest tests/test_rabbit.py -m integration`. Inspect actual markers and test names before selecting cases.

## Risk-based scope

| Change | Evidence needed |
|---|---|
| Pure validation/config | Targeted unit/config tests, lint, types |
| API or payment service | API/database tests, unit suite, relevant failure paths |
| Outbox or broker | Real broker/database tests, retry and duplicate scenarios |
| Models or migration | database-migration skill, isolated upgrade and schema/data checks |
| Webhook | Signature bytes, HTTP failure and retry tests; relevant database tests |
| Cross-cutting change | Full applicable suite, lint, format, types |

For documentation-only changes inspect links, paths and command accuracy; runtime tests may be unnecessary. Explain omissions. Never use production or shared services for destructive tests. Do not bypass sandbox or approval rules.
