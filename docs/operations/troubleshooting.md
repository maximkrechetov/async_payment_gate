# Troubleshooting

Use `docker compose ps` and `docker compose logs --tail=100 api outbox consumer` for local diagnosis. Redact secrets and sensitive payloads before sharing logs.

| Symptom | Inspect |
|---|---|
| API 401/422 | API key, idempotency header, request schema |
| Readiness 503 | PostgreSQL connectivity and migration state |
| Pending outbox | Broker availability, available_at, attempts, last_error |
| Pending payment | Outbox state, payments.new/retry/DLQ, consumer logs |
| Terminal payment, pending webhook | Crash gap or technical failure path |
| Failed webhook | HTTP response, reachable URL, timeout and attempts |

Readiness checks DB only, not broker or consumer. Do not purge queues, replay messages, reset payment state or delete volumes without explicit approval and an impact assessment. No automatic webhook recovery is implemented.

Evidence: `app/api/health.py`, `app/outbox_worker.py`, `app/services/processing.py`, `app/services/webhook.py`.
