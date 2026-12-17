# Configuration

Settings are independent BaseSettings sections, read `.env` and environment; settings are cached. `app/core/config.py` and `.env.example` are authoritative. Compose overrides hostnames and selected values.

| Prefix | Fields / defaults (non-secret) |
|---|---|
| POSTGRES_ | HOST localhost, PORT 5432, DB payments, POOL_SIZE 10, MAX_OVERFLOW 20, ECHO false; USER/PASSWORD |
| RABBITMQ_ | HOST localhost, PORT 5672, VHOST /; USER/PASSWORD |
| OUTBOX_ | POLL_INTERVAL 1, BATCH_SIZE 50, BASE_DELAY 1, MAX_DELAY 60 |
| RETRY_ | MAX_ATTEMPTS 3, BASE_DELAY 2 |
| GATEWAY_ | MIN_DELAY 2, MAX_DELAY 5, FAILURE_RATE 0.1 |
| WEBHOOK_ | TIMEOUT 5, MAX_ATTEMPTS 3, BASE_DELAY 1; SECRET |
| WEBHOOK_WORKER_ | POLL_INTERVAL 1, CONCURRENCY 5, ATTEMPT_DEADLINE 10, LEASE_DURATION 30, EXTRA_PORTS [], DEV_DESTINATIONS [] |
| none | APP_NAME, DEBUG false, API_PREFIX /api/v1, API_KEY |

Delay and timeout settings are in seconds. Defaults for credentials are demo-only; do not expose or reuse them in production. Migrations need only PostgreSQL settings.

The webhook worker uses a separate pool sized to its concurrency with zero overflow. It waits up to 5 seconds for a pool slot. Once a connection is acquired, its database operation deadline is 5 seconds including commit, with transaction-local lock and statement timeouts of 2 and 3 seconds. Its 10-second whole-attempt HTTP deadline is separate from the HTTPX operation timeout. The lease must exceed the attempt deadline by more than five seconds. The configured retry schedule must fit the 365-day maximum delay. For operations, count due pending jobs, due in-flight leases and terminal jobs by state in `webhook_deliveries`. Use `available_at` and the database clock to measure overdue age. Worker logs record the payment ID, attempt number, coarse outcome and HTTP duration.

The payment consumer uses its own PostgreSQL pool per process with the configured `POOL_SIZE` and `MAX_OVERFLOW`. Keep the consumer database at PostgreSQL's default READ COMMITTED isolation for the verified row-lock behavior. The consumer waits up to 5 seconds for an available pool slot and uses a transaction-local lock timeout of 12 seconds and an emulator deadline of 10 seconds. RabbitMQ prefetch is 5 per consumer process for the payment subscription. These limits are fixed in the current implementation. `RETRY_MAX_ATTEMPTS` and `RETRY_BASE_DELAY` govern logical gateway attempts. The infrastructure retry minimum delays are separately fixed at 2, 4 and 8 seconds.

## Worker destination policy

The worker reads two strict JSON arrays at startup. Both default to empty. Unknown keys, duplicates, malformed values and coercions fail startup. Neither DEBUG nor a Docker profile activates an exception.

- `WEBHOOK_WORKER_EXTRA_PORTS` adds scheme and integer port pairs for public destinations only. Example: `[{"scheme":"https","port":8443}]`. Use http or https, ports 1–65535 and omit the existing defaults HTTP/80 and HTTPS/443.
- `WEBHOOK_WORKER_DEV_DESTINATIONS` permits HTTP/9000 only for the exact demo authorities in [local setup](../development/local-setup.md). The host webhook requires explicit canonical RFC1918 or ULA addresses. Each loopback literal requires itself as its sole pin. Every resolved address must match. No broad ranges, wildcards or automatic refresh.

Any caller with API access can select an enabled demo destination. Keep the exception confined to synthetic tests. New and pending jobs use the current policy on each reservation. No ambient proxies, SSL_CERT_FILE or SSL_CERT_DIR overrides apply. Use the verified default HTTPX trust bundle. Plan for incompatible private CAs, proxy requirements and existing internal endpoints before rollout. See [ADR-0006](../decisions/ADR-0006-webhook-destination-policy.md).
