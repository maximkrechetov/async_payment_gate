# Plan: Payment replay conflicts

- Task ID: TD-004
- Status: Completed
- Created / updated: 2026-12-17
- Baseline: fix/td-003-webhook-ssrf at dda071a
- Related issue / ADR / limitation: ADR-0007

## Objective and acceptance criteria

- AC-1: Equivalent requests replay with 202 and current status. Conflicts return a fixed 409 without replay header.
- AC-2: Preserve validation, authentication and one payment and event under concurrent requests.
- AC-3: Synchronize API documentation and instructions, review and run the full local gate.

## Scope and non-goals

Payment creation, OpenAPI, regression tests and documentation. No schema, broker or worker changes.

## Current behavior and evidence

At baseline PaymentService.create and test_replay_returns_current_status accept changed bodies.

## Proposed approach and decisions

Compare validated input after rollback against stored fields, using PostgreSQL JSONB equality. See ADR-0007.

## Approval record

2026-12-17 maintainer approved breaking v1 changes, tests, documentation and scoped instruction updates for the demo.

## Execution milestones

M1 main agent implements API and tests. M2 main agent synchronizes docs and instructions. M3 independent review and local verification.

## Verification matrix

- Initial targeted `uv run --locked pytest tests/test_api_payments.py -x` passed (54 tests, exit 0) before review additions.
- Native Windows `uv run --locked python scripts/tasks.py check-all` failed the IPv6 loopback test (219 passed, 1 failed in non-integration, 116 integration passed, exit 1).
- Final working tree over dda071a, Python 3.13.18, `uv run --locked python scripts/tasks.py check-all` with WEBHOOK_TEST_IPV6_IMAGE=sha256:a208a801f86c68ab6afa526f8820b8fd52945dfd180bb4de22d3facfe9d3f94b per local setup passed (exit 0). Ruff lint and format, mypy, validate-ai, Docker, 219 non-integration and 117 integration passed, zero skipped. IPv6 verified on isolated Linux only. Git diff whitespace and 65 local links checked.

## Risks and open questions

Older clients may misinterpret 409. No live clients reported.

## Progress and decision log

2026-12-17 replaced proposed v2 with in-place v1 change. M1 and M2 complete. Independent code review found two test gaps. Added unrelated IntegrityError propagation and normalization coverage for array order, numeric equality and whitespace.

## Handoff

M1 through M3 complete. No pending implementation. CI jobs have not run here.

## Closure

AC-1 through AC-3 met locally. Updated README, OpenAPI, ADR, domain and lifecycle docs, test map, register and scoped instructions. No exceptions or deployment. Native Windows IPv6 remains unavailable.
