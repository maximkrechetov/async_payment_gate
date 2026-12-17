# Local setup

Install Python 3.13+, uv and Docker with Compose. From repository root copy `.env.example` to `.env` (PowerShell: `Copy-Item .env.example .env` if absent). Keep secrets local. For a fresh isolated demo run `docker compose --profile demo up -d --build --scale webhook-worker=0` and start the worker as described below.

For host development, run `uv sync --locked` and `docker compose up -d db rabbitmq`. Verify the disposable DB target before running `uv run alembic upgrade head`. In separate terminals run `uv run uvicorn app.main:app --reload`, `uv run python -m app.outbox_worker`, `uv run faststream run app.consumer:app` and `uv run python -m app.webhook_worker`. Use Docker or WSL for the relay on Windows because it uses `loop.add_signal_handler`. Use a receiver reachable from the webhook worker. Compose service names such as `webhook` resolve inside the Compose network.

Swagger: localhost:8000/docs; health: /health/live and /health/ready. `docker compose down` stops the stack; `down -v` deletes volumes and requires approval.

Evidence: `README.md`, `docker-compose.yml`, `app/outbox_worker.py`.

## Demo worker

Use only a fresh isolated project with synthetic data. Wait for migrations and the receiver to start. Inspect the receiver address and confirm it belongs to the intended service on the single Compose network. In a POSIX shell run the worker in the foreground.

```bash
receiver=$(docker compose --profile demo ps -q webhook)
ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$receiver")
printf '%s\n' "$ip"
pins=$(printf '[{"scheme":"http","host":"webhook","port":9000,"addresses":["%s"]}]' "$ip")
docker compose --profile demo run --rm --no-deps -e WEBHOOK_WORKER_DEV_DESTINATIONS="$pins" webhook-worker
```

Stop the worker before receiver recreation and recheck the address before restarting. Avoid running another unconfigured worker on this queue. The base Compose file does not forward these new settings automatically.

For a host worker targeting the published receiver, set `WEBHOOK_WORKER_DEV_DESTINATIONS` to `[{"scheme":"http","host":"127.0.0.1","port":9000,"addresses":["127.0.0.1"]}]` and use `http://127.0.0.1:9000/hook`. IPv6 loopback uses host and pin `::1` with a bracketed URL. Stop delivery and remove the exception after local testing.

### IPv6 test environment

When local IPv6 loopback is forbidden, set `WEBHOOK_TEST_IPV6_IMAGE` for pytest only to the full sha256 ID of a trusted local Linux test image with Python, the locked runtime and pytest dependencies, and working directory /code. The fallback test then runs as integration with its current source mounted read-only and Docker networking disabled. Without this setting it runs directly on the host. A failure to run the test fails verification.
