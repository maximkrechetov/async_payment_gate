# Local setup

Install Python 3.13+, uv and Docker with Compose. From repository root copy `.env.example` to `.env` (PowerShell: `Copy-Item .env.example .env` if absent). Keep secrets local. For the complete demo use `docker compose --profile demo up -d --build` and `docker compose logs -f api outbox consumer webhook-worker webhook`.

For host development, run `uv sync --locked` and `docker compose up -d db rabbitmq`. Verify the disposable DB target before running `uv run alembic upgrade head`. In separate terminals run `uv run uvicorn app.main:app --reload`, `uv run python -m app.outbox_worker`, `uv run faststream run app.consumer:app` and `uv run python -m app.webhook_worker`. Use Docker or WSL for the relay on Windows because it uses `loop.add_signal_handler`. Use a receiver reachable from the webhook worker. Compose service names such as `webhook` resolve inside the Compose network.

Swagger: localhost:8000/docs; health: /health/live and /health/ready. `docker compose down` stops the stack; `down -v` deletes volumes and requires approval.

Evidence: `README.md`, `docker-compose.yml`, `app/outbox_worker.py`.
