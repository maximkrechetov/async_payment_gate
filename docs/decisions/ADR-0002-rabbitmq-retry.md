# ADR-0002: RabbitMQ retry topology

Status: Observed — rationale inferred, pending confirmation

## Observed design

Retry queue uses per-message TTL and dead-letter routing back to the main exchange.

## Inferred rationale

Delay retries without sleeping in the handler. Original alternatives and decision date are unknown.

## Consequences

Actual acknowledgement semantics and retry publication failures require verification.

## Evidence

`app/broker/topology.py; app/broker/publisher.py; app/broker/handlers.py`. See [known limitations](../engineering/known-limitations.md).
