---
name: code-review
description: Review a diff, pull request or proposed code change in async_payment_gate for concrete defects, regressions, missing tests and violated payment or messaging invariants. Use for review, not implementation.
---

# Code Review

Follow applicable AGENTS.md. Review-only requests are read-only; do not fix findings without a separate request.

## Workflow

1. Establish review scope and comparison base. Inspect git status and relevant staged/unstaged diffs or the requested commit range; do not assume a clean tree. If Git history is unavailable, state the scope actually inspected.
2. Read affected local instructions, surrounding code, callers, tests and relevant README contracts. Trace changed behavior across HTTP, database, broker and external effects. Load relevant domain skills only when needed.
3. Check correctness, failure handling, async resource lifetimes, transaction boundaries, compatibility and test adequacy. Prefer concrete regressions over style preferences.
4. Check the project-specific invariants below. Distinguish newly introduced defects from pre-existing limitations; do not attribute old risks to the diff without evidence.
5. Use code-change-verification for requested or necessary safe checks. Use security-review for changed trust boundaries. Never claim checks ran if they did not.
6. Report actionable findings first, ordered by severity. Include file and line, triggering scenario, impact and a concise suggested direction. Separate questions and residual risks from confirmed findings.

## Project review checklist

- Payment and outbox insert atomicity; HTTP replay and unique-key races.
- Decimal precision, status transitions and business decline versus technical failure.
- Concurrent consumer calls, duplicate delivery and gateway side effects.
- Outbox row locks, publication/commit failure window and distinct retry policies.
- Event compatibility, message identifiers, ACK/reject, retry and DLQ semantics.
- Webhook signature bytes, status isolation and crash recovery limitations.
- Migration compatibility, advisory lock, ENUM values and constraints.
- Tests assert durable effects and side-effect counts, not merely successful return values.

## Findings format

Use Critical / High / Medium / Low based on impact and likelihood; mark uncertainty explicitly. Cite `path:line` and evidence. Avoid speculative findings and duplicate reports. If no actionable findings, say so and list scope, unrun checks and remaining uncertainty. A clean review is not proof of correctness.
