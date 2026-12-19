# Architecture decision records

Status `Observed — rationale inferred, pending confirmation` identifies historical observations. Status `Accepted` records approved decisions. New decisions use the template, start Proposed and become Accepted after approval. Keep superseded records and link replacements.

- [ADR-0001: Transactional outbox](ADR-0001-transactional-outbox.md)
- [ADR-0002: RabbitMQ retry topology](ADR-0002-rabbitmq-retry.md)
- [ADR-0003: Separate webhook outcome](ADR-0003-webhook-outcome.md)
- [ADR-0004: Serialize payment processing in PostgreSQL](ADR-0004-payment-concurrency.md) (Accepted)
- [ADR-0005: Persist webhook delivery intent in PostgreSQL](ADR-0005-durable-webhook-delivery.md) (Accepted)
- [ADR-0006: Enforce webhook destination policy at connection time](ADR-0006-webhook-destination-policy.md) (Accepted)
- [ADR-0007: Reject conflicting payment requests in v1](ADR-0007-idempotency-conflict.md) (Accepted)
- [ADR-0008: Classify payment processing failures by origin](ADR-0008-consumer-failure-classification.md) (Accepted)
- [ADR-0009: Outbox quarantine](ADR-0009-outbox-quarantine.md) (Accepted)
- [ADR template](ADR-TEMPLATE.md)
