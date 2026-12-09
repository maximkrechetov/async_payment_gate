# Refactoring

Primary skill: `refactoring`. See [workflow index](README.md) for shared rules.

## Stages and gates

1. Define structural goal and observable behavior to preserve. Establish baseline tests and record pre-existing failures.
2. Plan independently verifiable steps; separate behavior changes into separately approved work. Gate: significant architecture changes require explicit approval.
3. Implement scoped steps with one writer per file; preserve transaction, retry, signature and API semantics.
4. Compare baseline and final behavior using relevant tests and `code-change-verification`; use independent review for material changes.
5. Resolve findings, rerun checks and synchronize documentation. Do not claim equivalence if required evidence is missing.
