# Transactional outbox

`PaymentService.create` flushes the payment, adds a `payment.created` outbox row with JSON event payload, then commits. No broker connection is required by the API.

The relay selects pending rows due now or already at the failure limit, ordered by creation and UUID, with FOR UPDATE SKIP LOCKED. It holds one transaction across sequential publishes. Complete event identity and logical attempt 1 must already be present. The relay uses the persisted routing key and the row UUID as persistent AMQP message_id. The payload event_id remains distinct.

### Publication outcomes

| Current evidence | Effect on successful batch commit |
|---|---|
| Correlated positive ACK with confirms and mandatory returns enabled | PUBLISHED, retain count and uncertainty, set published_at, clear last_error |
| Correlated 312 NO_ROUTE or proven pre-send failure | publish_failed, retain prior uncertainty |
| Negative confirmation, ambiguous error, absent or unexpected result, invalid correlation | publish_unknown, set publication_uncertain |
| Invalid stored event | invalid_event, retain prior uncertainty |

A 312 return wins over its trailing ACK. Each handled failure consumes one slot. A verified retirement allows later independent rows to proceed. No automatic resend occurs within the cycle. A blocked call with no result has no disposition yet. Cancellation or fatal cleanup can roll back all updates including earlier rows, while messages may already have reached queues. An external restart can repeat those sends. The committed budget cannot limit physical sends. See [ADR-0010](../decisions/ADR-0010-confirmed-outbox-publication-outcomes.md).

Each committed validation or publication failure spends one slot. The default 20th parks the row with the increment. Earlier failures use capped exponential delay. Legacy counts at or over the limit bypass validation, sending and backoff even with future availability. TD-009 remains separate. Committed counts survive restart. The 19 default waits total 843 seconds for prompt failures. A prolonged outage can park many events. Startup or a blocked publish can stall progress indefinitely.

Rollback can lose count and uncertainty updates after a broker send. Unknown commit results are reconciled by subsequent fresh polling. Physical calls and external effects may repeat. The publication_uncertain flag persists across further failures, success and redrive. False cannot prove absence of earlier sends. No payment transition occurs on exhaustion. An undelivered payment may remain pending. Only [operator redrive](../operations/troubleshooting.md) restores eligibility through an audited generation reset. See [ADR-0009](../decisions/ADR-0009-outbox-quarantine.md).
