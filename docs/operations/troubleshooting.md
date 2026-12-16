# Troubleshooting

Use `docker compose ps` and `docker compose logs --tail=100 api outbox consumer webhook-worker` for local diagnosis. Redact secrets and sensitive payloads before sharing logs.

| Symptom | Inspect |
|---|---|
| API 401/422 | API key, idempotency header, request schema |
| Readiness 503 | PostgreSQL connectivity and migration state |
| Pending outbox | Broker availability, available_at, attempts, last_error |
| Pending payment | Outbox state, payments.new/retry/DLQ, consumer logs |
| Terminal payment, pending webhook | Job existence, state and due time, worker health, and eligibility for legacy or technical exhaustion |
| Failed webhook | Coarse outcome and reservation count. Unknown outcome can mean the receiver already applied the POST |

API readiness covers PostgreSQL. Inspect webhook worker status and job backlog separately. Workers recover eligible due jobs and expired leases automatically. Historical payments without delivery jobs and terminal exhausted jobs require a separate operator decision before any replay. Queue purge, manual replay, state reset and volume deletion require explicit approval.

Evidence: `app/api/health.py`, `app/outbox_worker.py`, `app/services/processing.py`, `app/services/webhook.py`.
