# Configuration

Settings are independent BaseSettings sections, read `.env` and environment; settings are cached. `app/core/config.py` and `.env.example` are authoritative. Compose overrides hostnames and selected values.

| Prefix | Fields / defaults (non-secret) |
|---|---|
| POSTGRES_ | HOST localhost, PORT 5432, DB payments, POOL_SIZE 10, MAX_OVERFLOW 20, ECHO false; USER/PASSWORD |
| RABBITMQ_ | HOST localhost, PORT 5672, VHOST /; USER/PASSWORD |
| OUTBOX_ | POLL_INTERVAL 1, BATCH_SIZE 50, BASE_DELAY 1, MAX_DELAY 60, MAX_FAILURES 20 |
| RETRY_ | MAX_ATTEMPTS 3, BASE_DELAY 2 |
| GATEWAY_ | MIN_DELAY 2, MAX_DELAY 5, FAILURE_RATE 0.1 |
| WEBHOOK_ | TIMEOUT 5, MAX_ATTEMPTS 3, BASE_DELAY 1; SECRET |
| WEBHOOK_WORKER_ | POLL_INTERVAL 1, CONCURRENCY 5, ATTEMPT_DEADLINE 10, LEASE_DURATION 30, EXTRA_PORTS [], DEV_DESTINATIONS [] |
| none | APP_NAME, DEBUG false, API_PREFIX /api/v1, API_KEY |

Delay and timeout settings are in seconds. Defaults for credentials are demo-only; do not expose or reuse them in production. Migration connections use PostgreSQL settings. Shared settings must also validate during import.

The webhook worker uses a separate pool sized to its concurrency with zero overflow. It waits up to 5 seconds for a pool slot. Once a connection is acquired, its database operation deadline is 5 seconds including commit, with transaction-local lock and statement timeouts of 2 and 3 seconds. Its 10-second whole-attempt HTTP deadline is separate from the HTTPX operation timeout. The lease must exceed the attempt deadline by more than five seconds. The configured retry schedule must fit the 365-day maximum delay. For operations, count due pending jobs, due in-flight leases and terminal jobs by state in `webhook_deliveries`. Use `available_at` and the database clock to measure overdue age. Worker logs record the payment ID, attempt number, coarse outcome and HTTP duration.

The payment consumer uses its own PostgreSQL pool per process with the configured `POOL_SIZE` and `MAX_OVERFLOW`. Keep the consumer database at PostgreSQL's default READ COMMITTED isolation for the verified row-lock behavior. The consumer waits up to 5 seconds for an available pool slot and uses a transaction-local lock timeout of 12 seconds and an emulator deadline of 10 seconds. RabbitMQ prefetch is 5 per consumer process for the payment subscription. These limits are fixed in the current implementation. `RETRY_MAX_ATTEMPTS` and `RETRY_BASE_DELAY` govern logical gateway attempts. The infrastructure retry minimum delays are separately fixed at 2, 4 and 8 seconds.

## Worker destination policy

The worker reads two strict JSON arrays at startup. Both default to empty. Unknown keys, duplicates, malformed values and coercions fail startup. Neither DEBUG nor a Docker profile activates an exception.

- `WEBHOOK_WORKER_EXTRA_PORTS` adds scheme and integer port pairs for public destinations only. Example: `[{"scheme":"https","port":8443}]`. Use http or https, ports 1–65535 and omit the existing defaults HTTP/80 and HTTPS/443.
- `WEBHOOK_WORKER_DEV_DESTINATIONS` permits HTTP/9000 only for the exact demo authorities in [local setup](../development/local-setup.md). The host webhook requires explicit canonical RFC1918 or ULA addresses. Each loopback literal requires itself as its sole pin. Every resolved address must match. No broad ranges, wildcards or automatic refresh.

Any caller with API access can select an enabled demo destination. Keep the exception confined to synthetic tests. New and pending jobs use the current policy on each reservation. No ambient proxies, SSL_CERT_FILE or SSL_CERT_DIR overrides apply. Use the verified default HTTPX trust bundle. Plan for incompatible private CAs, proxy requirements and existing internal endpoints before rollout. See [ADR-0006](../decisions/ADR-0006-webhook-destination-policy.md).

## Outbox settings

OUTBOX_MAX_FAILURES counts committed failures including the first (integer 1–100, default 20). OUTBOX_BATCH_SIZE accepts 1–2147483647, a technical upper bound. Size batches for available memory and lock duration. Use ASCII digits for integer environment values. OUTBOX_BASE_DELAY, OUTBOX_MAX_DELAY and OUTBOX_POLL_INTERVAL accept finite decimal seconds from 0.000001 to 31536000 inclusive. A lower cap than base applies immediately. Missing fields take defaults. Empty, zero, negative, fractional integer and non-finite inputs fail validation. Parent OUTBOX JSON conflicts with prefixed settings and is rejected even in dotenv. These checks tighten previous configuration and can prevent startup of any process importing shared settings.

Environment wins over dotenv for each prefixed field. Check the effective process environment. The existing Compose file interpolates default values for empty variables and does not forward OUTBOX_MAX_FAILURES. Use the default or explicitly supply it to the process via deployment tooling. Stop and drain all old relays before changing settings. Use identical values across workers. Lowering N applies to existing pending rows on their next selection, including those due in the future at or above N. Raising it never redrives parked rows. See [outbox recovery](troubleshooting.md).

With default N=20 the 19 scheduled delays total 843 seconds (63 seconds plus thirteen 60-second waits). This is a nominal backoff sum. A blocked publication has no deadline. Lower delays during a prolonged outage can put many events into quarantine quickly.

### Verify an explicit relay limit

Use the actual worker environment. This PowerShell example checks only the five non-secret outbox settings. Seven is an illustrative limit. On native Windows this procedure verifies settings only. The relay uses `loop.add_signal_handler` and requires a compatible runtime such as Linux.

```powershell
$env:OUTBOX_MAX_FAILURES = '7'
uv run --offline --locked python -B -c "from app.core.config import settings; assert settings.outbox.max_failures==7; print(settings.outbox.model_dump())"
```

With the other defaults expect batch 50, poll 1, base 1 and cap 60. In the target Linux shell set `export OUTBOX_MAX_FAILURES=7` and repeat the Python settings check there. After the [rollout checks](troubleshooting.md), start the approved worker with `uv run --locked python -m app.outbox_worker` from that verified environment. Confirm the startup log includes `max_failures=7`. Remove the override from the administrative shell when done. Avoid exporting the setting to unrelated processes.

The existing Compose service maps only poll, batch, base and cap. Changing a host variable or dotenv file alone does not ensure the relay container receives the new key. For container deployments inject the explicit key through approved process configuration, verify the same settings inside that environment before enabling the relay, then confirm each worker's startup value. Do not mix workers running different limits.
