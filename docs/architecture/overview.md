# Architecture overview

The service accepts asynchronous payment requests and uses an emulator, not a real payment provider. Python 3.13+, FastAPI, Pydantic, async SQLAlchemy, PostgreSQL, RabbitMQ/FastStream and Alembic form the runtime stack.

```mermaid
flowchart LR
 Client --> API --> DB[(PostgreSQL)]
 DB --> Relay --> RabbitMQ --> Consumer
 Consumer --> DB
 Consumer --> Emulator
 Consumer --> Webhook[External webhook]
```

API acceptance is not payment completion. The API writes payment and outbox in one transaction; the relay publishes separately; the consumer commits the outcome before sending a webhook. No distributed exactly-once guarantee exists. See [lifecycle](payment-lifecycle.md), [outbox](transactional-outbox.md), [messaging](messaging.md), and [limitations](../engineering/known-limitations.md).

Evidence: `app/main.py`, `app/services/payments.py`, `app/outbox_worker.py`, `app/services/processing.py`, `docker-compose.yml`.
