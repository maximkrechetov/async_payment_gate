# Architecture change

Primary skill: `feature-development`. See [workflow index](README.md) for shared rules.

## Stages and gates

1. Create a persistent plan when authorized. Inspect relevant architecture, domain and known limitations documents and confirm against code.
2. Use architect and relevant specialists for analysis; compare alternatives, failure modes, compatibility, migration, rollout and recovery. Draft a Proposed ADR using [ADR template](../decisions/ADR-TEMPLATE.md).
3. Gate: obtain explicit maintainer approval for the decision and implementation scope. Do not mark ADR Accepted without evidence of approval.
4. Sequence implementation by dependencies; coordinate file ownership. Use database-migration, payment-processing, transactional-outbox or rabbitmq-messaging as relevant.
5. Verify acceptance and failure scenarios, including migration on isolated resources where relevant. Obtain independent code and security review as appropriate.
6. Resolve findings, rerun affected checks, update docs and ADR evidence. Record residual risks and closure in the plan.
