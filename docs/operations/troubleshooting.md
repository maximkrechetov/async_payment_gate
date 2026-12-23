# Troubleshooting

Use `docker compose ps` and `docker compose logs --tail=100 api outbox consumer webhook-worker` for local diagnosis. Redact secrets and sensitive payloads before sharing logs.

| Symptom | Inspect |
|---|---|
| API 401/422 | API key, idempotency header, request schema |
| Readiness 503 | PostgreSQL connectivity and migration state |
| Pending outbox | Broker availability, available_at, attempts, last_error |
| Pending payment | Outbox state, payments.new/retry/DLQ, consumer logs |
| Terminal payment, pending webhook | Job existence, state and due time, worker health, and eligibility for legacy or technical exhaustion |
| Failed webhook before exhaustion | Check the latest outcome and safe diagnostic. A policy rejection or definitive no-data result ends the job immediately. |
| destination_blocked in the demo | Stop claims and drain the worker. Verify the receiver IP and exact authority, then [update the operator pin](../development/local-setup.md#demo-worker) before resuming. Terminal jobs stay terminal. |
| dns_timeout or dns_unavailable | Check trusted resolver health and capacity. An outstanding OS lookup can retain a slot after cancellation. Ambiguous failures retry within the stored budget. |

API readiness covers PostgreSQL. Inspect webhook worker status and job backlog separately. Workers recover eligible due jobs and expired leases automatically. Historical payments without delivery jobs and terminal exhausted jobs require a separate operator decision before any replay. Queue purge, manual replay, state reset and volume deletion require explicit approval.

A final rejection describes that reservation alone. An earlier unknown POST may have reached the receiver. The latest outcome and error replace earlier values. Use the payment ID for reconciliation and keep the receiver idempotent. Do not copy URLs, query strings, credentials, payloads, signatures or raw exceptions into diagnostics.

During rollback keep workers paused until a build enforcing [ADR-0006](../decisions/ADR-0006-webhook-destination-policy.md) is available. Disable automatic restarts and preserve existing jobs. See the [deployment sequence](../architecture/webhook-delivery.md).

Evidence: `app/api/health.py`, `app/outbox_worker.py`, `app/services/processing.py`, `app/services/webhook.py`.

## Outbox publication incidents

Use the row UUID and the local publisher generation when comparing observations within one relay. The publisher generation changes with connection ownership and is independent of the database redrive generation. An outbox_observation describes the publication or lifecycle phase. Only outbox_retry_committed and outbox_quarantined follow confirmed transaction completion. Always reconcile the database after interruption.

| Observation | Operator action |
|---|---|
| no_route | Verify the payments exchange, stored key and effective queue binding. Restore the authorized binding before retry. A confirmed return records publish_failed without clearing earlier uncertainty. |
| nack | Check queue limits and rejection policies. A second queue may have received the event. Reconcile downstream effects. |
| unknown, unexpected_result, correlation_mismatch | Treat delivery as possible. Check transport health and locked client versions. Review any publish_unknown quarantine with manual reconciliation. |
| retiring, closed, reconnected | A connection can recover while its publisher is being retired. Confirm that work resumes with fresh ownership after ambiguous calls. |
| cleanup_failed or outbox_fatal | Stop restart loops. Verify termination of the affected process, old connections and outstanding DB transactions. Check configuration and broker health before a controlled restart. A second apparent close cannot prove cleanup. |

Publication and cleanup have no application deadline (TD-015). A hung operation can hold a batch open. Cancellation, fatal cleanup and rollback can erase failure accounting and uncertainty for the entire uncommitted batch. Previously accepted messages may still arrive. Restart can send them again even with stable IDs. The committed budget is not a physical send limit.

Drain all old relays and verify that no old publishers remain before rollout. Mixed versions can still mark unroutable messages published. Pause and repair forward on regression. Keep quarantined records parked until authorized recovery. A pending payment with a historical PUBLISHED row is insufficient evidence of loss. Investigate individual broker, consumer, gateway and payment traces under authorized access. No automatic replay or PUBLISHED redrive is supported.

### Incident recovery sequence

1. Classify the observed failure using the table above.
2. Correlate safe diagnostics with the row and publisher generation. Check commit evidence separately.
3. Verify the exchange, effective bindings and alternate exchange policies.
4. Restore the required route or dependency. Resolve any failed cleanup before restarting.
5. Inspect PENDING and QUARANTINED inventory, including age, due time and failure counts.
6. Allow eligible PENDING rows to retry through the relay.
7. Use the existing authorized procedure below only for eligible quarantined rows. Complete required reconciliation before redrive.
8. Account for duplicate effects even if the latest observation was a confirmed return.
9. Verify durable state, generation and any receipt from a fresh read. Verify downstream processing independently.
10. Escalate unresolved historical or cleanup ambiguity to the maintainer. Preserve evidence and suspend affected recovery.

### ADR-0010 rollout and rollback

Stop old workers from taking new batches, drain active batches and reconcile unresolved sends against durable state and downstream evidence. Verify that old publishers have terminated. Check exchange bindings, alternate exchange policies and authorized recovery access. This change requires no migration on the ADR-0009 schema.

Start one corrected relay. Verify a healthy routed publication and its committed state. Monitor pending age, failure categories and quarantine inventory before scaling corrected workers. Mixed old and new workers are unsafe.

On regression stop affected relays, preserve database state, quarantine, audit history and evidence, investigate and repair forward. Returning to the previous relay restores the false-success path.

## Outbox recovery (ADR-0009)

Only trusted administrators with authorized shell and database access may use the CLI. Verify the target database, disable SQL echo and verbose payload logging, and use an approved maintenance environment. DB current_user may be shared. It identifies the effective database role. The CLI has no personal identity verification, public endpoint, scheduler or broker publication path.

Run these checks at rollout, during routine operations and after incidents. Escalate a nonzero count to the responsible operator. Also check relay activity and the oldest due pending event. An empty quarantine does not establish worker health.

```sh
uv run --locked python -m scripts.outbox_admin count
uv run --locked python -m scripts.outbox_admin list --limit 100
uv run --locked python -m scripts.outbox_admin list --limit 100 --after "$QUARANTINED_AT,$OUTBOX_ID"
```

Use the timestamp with timezone and UUID of the previous page's last row. Limit 1–500. Each read is a new snapshot. Restart pagination to rescan a changing inventory. The database is authoritative across process restarts. outbox_quarantined logs are emitted after observed commit and may be absent after a crash or unknown commit. There is no guaranteed notification. Do not copy raw legacy errors, payloads, secrets or URLs into incident notes.

1. For invalid_event inspect original identity and linkage through an authorized data review. Never patch a payload to force replay. For limit_reached check legacy counts and settings. For publish_unknown or publish_failed inspect broker connectivity, routing, queues, retries and DLQ. Fix the cause first.
2. Check payment state, logical attempts and possible external effects. Empty queues and PENDING do not rule out prior delivery. Explicitly reconcile every uncertain history. Only a complete payment.created event on payments.new, linked to a pending payment at zero attempts, can be redriven. Escalate other records separately.
3. For one selected row use list fields `outbox_id` for `--outbox-id` and `redrive_generation` for `--generation`. Generate a fresh UUID for `--request-id` and retain it. Use reason manual_reconciliation for any uncertainty. Other allowed reasons are broker_restored and configuration_corrected. Acceptance of duplicate risk is mandatory for every command.

```sh
uv run --locked python -m scripts.outbox_admin redrive \
  --outbox-id "$OUTBOX_ID" --generation "$GENERATION" --request-id "$REQUEST_ID" \
  --reason manual_reconciliation --ack-possible-duplicate
```

4. Exit 0 returns a committed receipt, including on an identical replay. Exit 2 indicates refusal, 1 operational failure and 3 unresolved commit. After a lost response check the receipt by retrying only the identical command with the original token and generation. Never substitute a new ID to bypass uncertainty. A conflicting token or stale generation cannot authorize another reset. The next relay poll can process the row immediately. Confirm subsequent status separately.
5. The receipt closes the previous generation. outbox_redrives records the prior count, safe diagnosis, timestamp, uncertainty, effective role and reason independently of payment deletion. The application only inserts receipts. Restrict direct SQL access separately. The table cannot prevent a privileged operator from changing it.

### Verify eligibility and recovery

For a UUID selected from inventory, bind `:outbox_id` as a parameter in a trusted, read-only SQL client. These fields avoid payloads and legacy exception text.

```sql
SELECT o.id, o.status, o.attempts, o.quarantined_at, o.quarantine_reason,
       o.redrive_generation, o.publication_uncertain, o.published_at,
       p.status AS payment_status, p.attempts AS payment_attempts
FROM outbox o JOIN payments p ON p.id = o.payment_id
WHERE o.id = :outbox_id;

SELECT request_id, outbox_id, generation, failure_count, quarantine_reason,
       publication_uncertain, redriven_at
FROM outbox_redrives WHERE request_id = :request_id;
```

Check the receipt's request ID, row ID and closed generation against the approved request. After commit the live generation advances by one. It can already be published, retrying or quarantined again by the time you inspect it. Check the subsequent relay and consumer outcome separately. A normal publish return does not prove routing (TD-008). The sticky flag records observed ambiguity. A false value cannot exclude a previous send, especially after a crash or rollback.

If the payment has progressed or reached a terminal state, or identity validation fails, leave the event quarantined and discoverable via count and list. This requires retention of its parent payment. The existing payment deletion cascade removes the outbox row while prior independent audit receipts survive. Record operational UUID, generation, reason code and timestamps in the incident record. Escalate to payment and messaging owners for reconciliation, including possible prior gateway effects. Never edit the payload, delete the event, reset counters, change the payment or bypass the CLI checks. Resolve data repair or exceptional recovery through a separate approved procedure.

### Coordinated upgrade

1. Verify the intended database, backups, maintenance window and [effective settings](configuration.md). Check `alembic_version` for `0003_webhook_destination_policy` on an existing pre-upgrade installation. Stop on schema drift.
2. Count pending rows grouped by attempts and due time, including future rows at or above the intended limit. Compare with operator recovery capacity.
3. Disable restart policies for old relay instances and stop them. Do not allow mixed old and new relay execution.
4. Drain publication transactions and verify their locks have cleared. A stuck broker await may delay shutdown indefinitely. Reconcile forced interruptions for possible duplicates and unknown commits before proceeding.
5. Apply the approved Alembic upgrade under the existing advisory lock. Allow for exclusive access and CHECK scans. Keep new writers stopped until the enum transaction commits.
6. Verify revision `0004_outbox_quarantine`, enum labels, CHECK constraints, pending index, audit table, CLI count/list and redrive help. Use synthetic data only in isolation to exercise a reset.
7. Start one compatible relay and verify its logged limit. Old processes cannot enforce that limit.
8. Verify ordinary publication and the fall in over-limit pending rows, including those with future availability. Investigate blocked polls or transaction failures.
9. Check durable quarantine inventory and reconcile counts with preflight observations and intervening activity. Restoration alone leaves parked rows untouched.
10. Scale compatible relay instances with identical settings. Monitor pending age, publication progress and quarantine count.

Upgrade readers before they may deserialize the new enum label. The old API insert shape benefits from server defaults, but new ORM inserts require the expanded schema. Consumer and webhook workers keep their previous payment and job protocols. Shared settings validation can still prevent any process from starting. Check each environment, pause incompatible readers and recycle processes with stale schema metadata. No mixed-version deployment is certified by isolated tests.

### Forward repair

Standard downgrade from 0004 refuses before DDL. Stop incompatible relays and administrative writers. Preserve schema, quarantine rows, retry counts and audit history. If commit is ambiguous, inspect revision and catalogs from a fresh connection. Investigate the failure, approve a forward repair and resume only compatible workers after verification. Never start the old relay as rollback or silently replay events.
