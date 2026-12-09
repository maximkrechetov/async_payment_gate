---
name: security-review
description: Perform a defensive security review of async_payment_gate changes or components involving authentication, secrets, webhook URLs and signatures, payment integrity, untrusted input or deployment configuration.
---

# Security Review

Follow applicable AGENTS.md. Default to read-only defensive analysis. Do not probe live systems, send external webhooks, disclose secrets or modify security controls without authorization. Use isolated mocks and disposable resources for approved tests.

## Workflow

1. Define scope, assets and trust boundaries: HTTP clients, API key, PostgreSQL, RabbitMQ, gateway emulator, webhook destination and deployment configuration. Inspect relevant code and tests, not only README claims.
2. Trace untrusted data from request/event schemas to database, logs, outbound HTTP and responses. Inspect authentication, authorization assumptions, validation and resource limits.
3. Review the project-specific checklist below. Use payment-processing, rabbitmq-messaging or transactional-outbox when relevant. Treat known limitations as existing risks, not newly introduced findings unless the change worsens them.
4. Assess exploit prerequisites, impact and deployment assumptions. Distinguish confirmed code behavior from hypotheses requiring runtime validation. Do not infer production exposure from local defaults.
5. Propose scoped mitigations and regression tests. Obtain approval for breaking contracts, new production dependencies or architectural changes. Use code-change-verification for approved local checks.
6. Report findings with severity, file/line evidence, impact, prerequisites, mitigation and verification status. Redact secrets and sensitive payloads. State residual risks and unreviewed areas.

## Project checklist

- `app/api/security.py`, `app/api/payments.py`: X-API-Key enforcement, constant-time comparison, endpoint coverage and shared-key authorization assumptions. Do not assume tenant isolation exists.
- `app/core/config.py`, `.env.example`, Docker configuration: development defaults, secret injection, debug/SQL logging, broker/database exposure and least privilege. Never print real DSNs or credentials.
- `app/schemas/payments.py`, `app/services/webhook.py`: AnyHttpUrl validates syntax, not destination safety. Assess SSRF, DNS changes, redirects, private/link-local destinations and egress policy; preserve legitimate local demo behavior unless a change is approved. Use mocks for tests.
- Webhook HMAC-SHA256: sign exact transmitted bytes, preserve signature format, assess key handling and replay assumptions. Signing does not guarantee delivery or confidentiality.
- Payment integrity: Decimal precision, unique idempotency keys, concurrent gateway calls, duplicate events and unauthorized state transitions. Gateway is an emulator; do not claim real charges occurred.
- Input/resource limits: metadata size, request volume, retry amplification, timeouts, outbox growth and queue pressure.
- Logging and responses: inspect exception strings, URLs, metadata and payment fields for accidental disclosure.
- Dependencies: inspect pyproject.toml and uv.lock; do not claim vulnerability-free dependencies without current advisory evidence. Do not install scanners or contact external services without applicable permission.

## Verification

Prefer local regression tests with synthetic credentials and mocked destinations. Report static findings separately from reproduced issues. No live exploitation, production access or destructive operations.
