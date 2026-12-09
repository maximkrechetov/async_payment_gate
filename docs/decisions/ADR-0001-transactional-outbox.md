# ADR-0001: Transactional outbox

Status: Observed — rationale inferred, pending confirmation

## Observed design

Payment and outbox are committed together; relay publishes separately.

## Inferred rationale

Avoid coupling HTTP acceptance to broker availability. Original alternatives and decision date are unknown.

## Consequences

Duplicate publication is possible; polling and retry require operations.

## Evidence

`app/services/payments.py; app/outbox_worker.py`. See [known limitations](../engineering/known-limitations.md).
