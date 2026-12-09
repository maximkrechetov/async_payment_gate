# Feature development

Primary skill: `feature-development`. See [workflow index](README.md) for shared rules.

## Stages and gates

1. Define observable acceptance criteria, scope and non-goals; inspect existing API/event contracts and failure paths.
2. Select relevant technical skills and decide whether a persistent plan is needed. Gate: obtain required approvals before implementation.
3. Implement scoped changes; coordinate database, messaging and service ownership if delegated. Add acceptance and failure-path tests.
4. Verify with `code-change-verification`; request independent `code-review` for material changes and `security-review` when trust boundaries change.
5. Resolve findings, rerun affected checks and apply `docs-sync`. Gate: acceptance evidence and required checks or explicit exceptions before closure.
