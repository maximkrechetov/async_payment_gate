# Local setup

Install Python 3.13+, uv and Docker with Compose. From repository root copy `.env.example` to `.env` (PowerShell: `Copy-Item .env.example .env` if absent). Keep secrets local. For the complete demo use `docker compose --profile demo up -d --build` and `docker compose logs -f api outbox consumer webhook`.

For host development: `uv sync --locked`, `docker compose up -d db rabbitmq`, verify the disposable DB target, `uv run alembic upgrade head`. In separate terminals run `uv run uvicorn app.main:app --reload`, `uv run python -m app.outbox_worker`, `uv run faststream run app.consumer:app`. The relay uses `loop.add_signal_handler`, which may not work on native Windows; prefer Docker or WSL for that process. Container hostnames such as `webhook` are not generally resolvable by host processes. Use a receiver reachable from the consumer.

Swagger: localhost:8000/docs; health: /health/live and /health/ready. `docker compose down` stops the stack; `down -v` deletes volumes and requires approval.

Evidence: `README.md`, `docker-compose.yml`, `app/outbox_worker.py`.
