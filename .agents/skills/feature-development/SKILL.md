---
name: feature-development
description: Plan and implement a requested new feature or behavior change in async_payment_gate, coordinating relevant domain skills, contracts, tests and documentation.
---

# Feature Development

Follow applicable AGENTS.md. For analysis-only requests, do not edit files.

## Workflow

1. Establish requested behavior, acceptance criteria and non-goals. Inspect git status if available; preserve unrelated changes. Ask only about ambiguities that materially affect behavior or safety.
2. Trace the affected path from HTTP endpoint or event through services, persistence and external effects. Read relevant README sections, local instructions and tests. Identify API/event compatibility, transaction boundaries and failure scenarios.
3. Select specialized skills using the routing table below. Read their SKILL.md files before applying their procedures. For complex work prepare a concise plan with affected components, verification and risks. Obtain approval for changes requiring it under AGENTS.md; a plan is not itself approval.
4. Implement the smallest coherent change. Add or update tests for acceptance criteria and relevant failure paths. Keep unrelated refactoring out of scope.
5. Run targeted tests, then applicable broader checks. Review the diff for contract drift, accidental changes and missing tests. Update README and .env.example when affected.
6. Report implemented behavior, actual verification, assumptions and unresolved risks. Do not claim delivery guarantees beyond evidence.

## Skill routing

| Affected behavior | Skill |
|---|---|
| Payment creation, status, gateway or webhook | payment-processing |
| Atomic event writes or relay | transactional-outbox |
| Event contracts, retry or broker topology | rabbitmq-messaging |
| Models or schema changes | database-migration |
| Real database, broker or concurrency tests | integration-testing |

Use only relevant skills; multiple may apply. If a skill is missing, inspect the relevant code and instructions directly.

## Verification

Use targeted tests first, then apply `code-change-verification` for the relevant quality gates. Report Docker or environment blockers.
