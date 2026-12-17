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
