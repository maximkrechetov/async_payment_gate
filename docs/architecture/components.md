# Components

| Process | Entry point | Responsibility |
|---|---|---|
| API | `app.main:app` | HTTP, database only at runtime |
| Relay | `app.outbox_worker` | Poll and publish outbox |
| Consumer | `app.consumer:app` | Process payment events and commit eligible terminal outcomes with delivery jobs |
| Webhook worker | `python -m app.webhook_worker` | Reserve, send and recover PostgreSQL delivery jobs with its own DB pool and HTTP client |
| Migrate | `alembic upgrade head` | One-shot schema upgrade |
| Demo receiver | `scripts.webhook_receiver:app` | Optional demo HTTP receiver |

`app/api/` contains routers and dependencies; `app/services/` owns orchestration; `app/repositories/` contains persistence queries; `app/db/` owns models and sessions; `app/schemas/` defines contracts; `app/broker/` owns topology and retry publication; `app/core/` contains configuration and utilities. Sessions use `expire_on_commit=False`, `autoflush=False`; do not share sessions across concurrent tasks.

Evidence: `docker-compose.yml`, `app/db/session.py`, entry points above.
