---
name: refactoring
description: Refactor existing Python code or module boundaries in async_payment_gate while preserving observable behavior, contracts and operational semantics.
---

# Refactoring

Follow applicable AGENTS.md. For analysis-only requests, do not edit files.

## Workflow

1. Define the structural objective, scope and behavior that must remain unchanged. Inspect git status if available, callers, tests and applicable local instructions. Do not mix feature work or bug fixes into a behavior-preserving refactor.
2. Establish a baseline with relevant existing tests and checks. Record pre-existing failures. Add characterization tests for important untested behavior when feasible; if baseline checks cannot run, report the limitation and avoid claiming equivalence.
3. Identify affected boundaries: API response/authentication, event payloads, monetary precision, session ownership, commits/rollbacks, broker acknowledgements and retry timing, webhook bytes/signatures and configuration. Read payment-processing, transactional-outbox, rabbitmq-messaging, database-migration or integration-testing as applicable.
4. Plan small independently verifiable steps. Obtain explicit approval for significant architectural changes, new production dependencies or breaking contracts. If a proposed improvement changes behavior, separate it and seek agreement rather than calling it a refactor.
5. Apply focused changes using existing conventions. Avoid moving transaction ownership, changing exception classification or adding abstractions without a concrete benefit. Preserve unrelated user edits.
6. Rerun baseline and relevant broader checks after changes. Compare observable outcomes, external call counts and failure behavior where relevant. Review the diff for unintended schema, configuration or contract changes.
7. Update affected documentation and report structural improvements, baseline/final results, assumptions and any behavior not verified.

## Verification

Use targeted tests and relevant integration tests for affected boundaries, then apply `code-change-verification`. Do not claim behavior preservation solely from lint or type checks.
