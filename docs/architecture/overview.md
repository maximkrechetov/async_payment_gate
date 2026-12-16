# Architecture overview

The service accepts asynchronous payment requests and uses an emulator, not a real payment provider. Python 3.13+, FastAPI, Pydantic, async SQLAlchemy, PostgreSQL, RabbitMQ/FastStream and Alembic form the runtime stack.

```mermaid
flowchart LR
 Client --> API --> DB[(PostgreSQL)]
 DB --> Relay --> RabbitMQ --> Consumer
 Consumer --> DB
 Consumer --> Emulator
 DB --> Worker[Webhook worker] --> Webhook[External webhook]
```

The API writes payment and outbox in one transaction, and the relay publishes separately. The consumer commits an eligible terminal outcome and its webhook job together. The independent worker reserves attempts in PostgreSQL and sends the HTTP request after releasing its database session. Recovery can repeat a request after an uncertain result or loss of lease. See [lifecycle](payment-lifecycle.md), [outbox](transactional-outbox.md), [messaging](messaging.md), and [webhook delivery](webhook-delivery.md).

Evidence: `app/main.py`, `app/services/payments.py`, `app/outbox_worker.py`, `app/services/processing.py`, `docker-compose.yml`.
