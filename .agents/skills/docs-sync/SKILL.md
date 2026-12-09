---
name: docs-sync
description: Audit or update repository documentation after code, API, event, configuration, migration, or operational changes in async_payment_gate; distinguish implemented behavior from proposals and known limitations.
---

# Documentation Synchronization

Follow applicable AGENTS.md. For audit-only requests, report discrepancies without editing files.

## Sources and ownership

- README.md is the English quick start and contract summary. Keep detailed architecture, operational guidance and standard verification commands in the relevant docs/ pages.
- app/api/, app/schemas/ and app/services/ define actual API and payment behavior; tests provide evidence for covered scenarios.
- app/outbox_worker.py, app/repositories/outbox.py and app/broker/ define publication, retry and delivery behavior.
- app/core/config.py, .env.example, docker-compose.yml and Dockerfile define configuration and local deployment. Never copy real secrets.
- app/db/models.py and alembic/ define schema and migration history; pyproject.toml and uv.lock define tooling and dependencies.
- If docs/ or ADRs exist, inspect their index and ownership before editing. Do not invent documents or treat proposed decisions as accepted.

## Workflow

1. Establish scope and inspect git status/diff if available. Identify changed contracts, defaults, commands, operational behavior and affected documentation.
2. Read relevant implementation, tests and instructions. Record evidence with file paths; distinguish static observations from executed checks. If code and documented contracts conflict, report the discrepancy rather than silently choosing a new contract.
3. Classify each affected statement as current behavior, verified guarantee, known limitation, or proposal. Do not turn desired properties into existing guarantees.
4. Update the smallest authoritative section and related examples or links. Preserve language, terminology and unrelated content. Update .env.example for approved configuration changes using safe placeholders.
5. Check paths, commands, configuration names, API examples and cross-references against actual files. Run only relevant safe checks; use code-change-verification if needed. Do not execute destructive commands merely to validate documentation.
6. Report changed sections, evidence, unresolved discrepancies and checks actually performed.

## Project-specific checks

- Distinguish the gateway emulator from a real payment provider.
- Distinguish HTTP idempotency from concurrent consumer idempotency; do not promise exactly-once.
- Keep outbox, payment and webhook retry policies separate.
- Preserve the documented replay contract unless a change is approved.
- Describe webhook recovery and SSRF limitations accurately; re-check current code before repeating old findings.
- Do not silently rewrite accepted ADRs, business contracts or AGENTS.md to match a suspected regression. Route instruction changes to skill-maintenance.
