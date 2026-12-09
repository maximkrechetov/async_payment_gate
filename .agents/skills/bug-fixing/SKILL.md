---
name: bug-fixing
description: Investigate, reproduce and fix a reported defect, regression, failing test or unexpected behavior in async_payment_gate; distinguish diagnosis from implementation.
---

# Bug Fixing

Follow applicable AGENTS.md. For diagnosis-only requests, do not edit files.

## Workflow

1. Capture expected versus observed behavior, inputs, environment and evidence. Inspect git status if available and relevant code, tests and README. Redact secrets and sensitive payment data.
2. Reproduce with the smallest safe local case. Prefer existing tests and fixtures. If reproduction is blocked, state why and distinguish hypotheses from confirmed causes.
3. Trace the failing path and identify the root cause rather than masking symptoms. For payment/gateway/webhook use payment-processing; for relay use transactional-outbox; for broker use rabbitmq-messaging; for schema use database-migration; for infrastructure-dependent reproduction use integration-testing. Read the selected skills.
4. Check whether the observed behavior is an existing contract or known limitation in AGENTS.md. Do not silently change idempotency replay policy, delivery guarantees or architecture. Obtain required approval before such changes.
5. Add a regression test that fails for the intended reason before the fix when feasible. For concurrency coordinate independent tasks/sessions and count external effects; avoid relying on arbitrary sleeps. Never use live payment or production resources.
6. Apply a focused fix. Rerun the regression test and relevant neighboring cases. Do not suppress exceptions, weaken assertions or add retries merely to hide the failure.
7. Review the diff, update affected documentation and report root cause, reproduction evidence, fix, actual checks and remaining uncertainty.

## Verification

Use targeted `uv run --locked pytest <test-path> -k <expression>` (replace placeholders), then select the applicable task runner gates from `docs/development/quality-gates.md`. If a failing-before test was not possible, explain why. Distinguish a passing mock test from a verified database or broker guarantee.
