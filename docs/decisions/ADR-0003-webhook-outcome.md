# ADR-0003: Separate webhook outcome

Status: Observed — rationale inferred, pending confirmation

## Observed design

Payment outcome is committed before webhook delivery and delivery state is stored separately.

## Inferred rationale

Notification failure should not roll back a payment outcome. Original alternatives and decision date are unknown.

## Consequences

Crash gap and no durable recovery; technical exhaustion skips notification.

## Evidence

`app/services/processing.py; app/services/webhook.py`. See [known limitations](../engineering/known-limitations.md).
