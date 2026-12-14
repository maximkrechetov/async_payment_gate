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
| none | APP_NAME, DEBUG false, API_PREFIX /api/v1, API_KEY |

Delay and timeout settings are in seconds. Defaults for credentials are demo-only; do not expose or reuse them in production. Migrations need only PostgreSQL settings.

The payment consumer uses its own PostgreSQL pool per process with the configured `POOL_SIZE` and `MAX_OVERFLOW`. Keep the consumer database at PostgreSQL's default READ COMMITTED isolation for the verified row-lock behavior. The consumer waits up to 5 seconds for an available pool slot and uses a transaction-local lock timeout of 12 seconds and an emulator deadline of 10 seconds. RabbitMQ prefetch is 5 per consumer process for the payment subscription. These limits are fixed in the current implementation. `RETRY_MAX_ATTEMPTS` and `RETRY_BASE_DELAY` govern logical gateway attempts. The infrastructure retry minimum delays are separately fixed at 2, 4 and 8 seconds.
