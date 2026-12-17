import asyncio
import json
from datetime import timedelta
from uuid import uuid4

import aio_pika
import httpx
import pytest
from aio_pika.abc import HeadersType
from aio_pika.exchange import Exchange
from faststream.rabbit import RabbitBroker
from sqlalchemy import select, text

from app.broker import handlers
from app.broker.publisher import INFRA_RETRY_HEADER, PaymentEventPublisher, RetryPublicationError
from app.broker.topology import (
    DLQ,
    PAYMENTS_EXCHANGE,
    PAYMENTS_NEW_QUEUE,
    PAYMENTS_NEW_RK,
    RETRY_EXCHANGE,
    RETRY_QUEUE,
    RETRY_RK,
)
from app.core.config import GatewaySettings, WebhookSettings, WebhookWorkerSettings, settings
from app.core.exceptions import GatewayUnavailable
from app.db.models import Outbox, OutboxStatus, Payment, PaymentStatus
from app.outbox_worker import publish_batch
from app.schemas.events import PaymentCreatedEvent
from app.schemas.payments import PaymentCreate
from app.services.gateway import ChargeResult, PaymentGatewayEmulator
from app.services.payments import PaymentService
from app.services.processing import PaymentProcessor
from app.services.webhook import WebhookNotifier
from app.webhook_worker import WebhookWorker

pytestmark = pytest.mark.integration


async def wait_message(channel, queue_name: str):
    queue = await channel.declare_queue(queue_name, durable=True, passive=True)
    future = asyncio.get_event_loop().create_future()

    async def on_message(message):
        if not future.done():
            future.set_result(message)

    consumer_tag = await queue.consume(on_message)
    try:
        return await future
    finally:
        await queue.cancel(consumer_tag)


@pytest.fixture
async def channel(rabbit):
    conn = await aio_pika.connect_robust(rabbit)
    try:
        yield await conn.channel()
    finally:
        await conn.close()


async def test_retry_flow(rabbit, channel) -> None:
    from uuid import uuid4

    event = PaymentCreatedEvent(payment_id=uuid4(), attempt=2)
    message = aio_pika.Message(
        body=event.model_dump_json().encode(),
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        expiration=timedelta(seconds=settings.retry.base_delay),
        message_id=str(event.event_id),
    )
    exchange = await channel.declare_exchange(
        RETRY_EXCHANGE.name,
        type=aio_pika.ExchangeType.DIRECT,
        durable=True,
    )
    await exchange.publish(message, routing_key=RETRY_RK)

    async with asyncio.timeout(8):
        returned = await wait_message(channel, PAYMENTS_NEW_QUEUE.name)

    body = json.loads(returned.body)

    assert body["attempt"] == 2
    assert body["payment_id"] == str(event.payment_id)
    await returned.ack()


async def test_reject_lands_in_dlq(rabbit, channel) -> None:
    event = PaymentCreatedEvent(payment_id=uuid4(), attempt=3)
    exchange = await channel.get_exchange(PAYMENTS_EXCHANGE.name)
    await exchange.publish(
        aio_pika.Message(
            body=event.model_dump_json().encode(),
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=str(event.event_id),
        ),
        routing_key=PAYMENTS_NEW_RK,
    )

    async with asyncio.timeout(8):
        message = await wait_message(channel, PAYMENTS_NEW_QUEUE.name)
    await message.reject(requeue=False)

    async with asyncio.timeout(8):
        dead = await wait_message(channel, DLQ.name)
    assert json.loads(dead.body)["payment_id"] == json.loads(message.body)["payment_id"]
    await dead.ack()


async def test_consumer_gateway_retries_ack_then_reject(rabbit, channel, session_factory, monkeypatch) -> None:
    async with session_factory() as session:
        payment_id = (
            await PaymentService(session).create(
                PaymentCreate(
                    amount="10.00",
                    currency="EUR",
                    metadata={"force": "crash"},
                    webhook_url="http://receiver.test/hook",
                ),
                str(uuid4()),
            )
        ).payment.id

    gateway_calls: list[int] = []

    class Gateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            gateway_calls.append(payment.attempts)
            return await super().charge(payment)

    gateway = Gateway(GatewaySettings(min_delay=0, max_delay=0))
    monkeypatch.setattr("app.db.session.ConsumerSessionFactory", session_factory)
    monkeypatch.setattr(handlers, "get_gateway", lambda: gateway)
    publisher = PaymentEventPublisher(rabbit)
    monkeypatch.setattr(handlers, "publisher", publisher)
    broker = RabbitBroker(rabbit)
    broker.include_router(handlers.router)
    event = PaymentCreatedEvent(payment_id=payment_id)
    try:
        async with asyncio.timeout(12), broker:
            await broker.start()
            await broker.publish(event, exchange=PAYMENTS_EXCHANGE, routing_key=PAYMENTS_NEW_RK, persist=True)
            dead = await wait_message(channel, DLQ.name)
            assert PaymentCreatedEvent.model_validate_json(dead.body) == event.model_copy(update={"attempt": 3})
            assert dead.headers[INFRA_RETRY_HEADER] == 0
            assert dead.headers["x-death"][0]["reason"] == "rejected"
            await dead.ack()
    finally:
        await publisher.aclose()
    assert gateway_calls == [1, 2, 3]
    incoming = await channel.get_queue(PAYMENTS_NEW_QUEUE.name)
    assert await incoming.get(fail=False, timeout=2) is None
    async with session_factory() as session:
        payment = await session.get(Payment, payment_id)
        assert payment is not None
        assert payment.status is PaymentStatus.FAILED
        assert payment.attempts == 3


@pytest.mark.parametrize("scenario", ["same_attempt", "invalid_header", "publisher_outage"])
async def test_consumer_infrastructure_disposition(
    rabbit, channel, session_factory, monkeypatch, scenario: str
) -> None:
    async with session_factory() as session:
        payment_id = (
            await PaymentService(session).create(
                PaymentCreate(
                    amount="10.00",
                    currency="EUR",
                    metadata={"force": "succeed"},
                    webhook_url="http://receiver.test/hook",
                ),
                str(uuid4()),
            )
        ).payment.id
    gateway_calls: list[int] = []
    fallback_waits: list[float] = []
    webhook = asyncio.Event()

    class Gateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            gateway_calls.append(payment.attempts)
            if len(gateway_calls) == 1:
                raise TimeoutError("gateway outcome unknown")
            return await super().charge(payment)

    async def send_webhook(request: httpx.Request) -> httpx.Response:
        async with session_factory() as observer:
            stored = await observer.get(Payment, payment_id)
            assert stored is not None
            assert stored.status is PaymentStatus.SUCCEEDED
        webhook.set()
        return httpx.Response(200)

    gateway = Gateway(GatewaySettings(min_delay=0, max_delay=0))

    async def record_sleep(delay: float) -> None:
        fallback_waits.append(delay)

    monkeypatch.setattr("app.db.session.ConsumerSessionFactory", session_factory)
    monkeypatch.setattr(handlers, "get_gateway", lambda: gateway)
    monkeypatch.setattr(handlers, "sleep", record_sleep)
    publisher = PaymentEventPublisher(rabbit)
    monkeypatch.setattr(handlers, "publisher", publisher)
    broker = RabbitBroker(rabbit)
    broker.include_router(handlers.router)
    event = PaymentCreatedEvent(payment_id=payment_id)
    headers: HeadersType = {}
    if scenario == "invalid_header":
        headers[INFRA_RETRY_HEADER] = "invalid"
    retry_queue = await channel.get_queue(RETRY_QUEUE.name)
    retry_exchange = await channel.get_exchange(RETRY_EXCHANGE.name)
    if scenario == "publisher_outage":
        headers[INFRA_RETRY_HEADER] = 2
        await retry_queue.unbind(retry_exchange, RETRY_RK)
    try:
        async with (
            asyncio.timeout(10),
            httpx.AsyncClient(transport=httpx.MockTransport(send_webhook)) as client,
            broker,
        ):
            notifier = WebhookNotifier(client.post, WebhookSettings())
            worker = WebhookWorker(session_factory, notifier, WebhookWorkerSettings())
            await broker.start()
            await broker.publish(
                event, exchange=PAYMENTS_EXCHANGE, routing_key=PAYMENTS_NEW_RK, persist=True, headers=headers
            )
            if scenario != "same_attempt":
                dead = await wait_message(channel, DLQ.name)
                assert PaymentCreatedEvent.model_validate_json(dead.body) == event
                assert dead.headers["x-death"][0]["reason"] == "rejected"
                assert dead.headers[INFRA_RETRY_HEADER] == headers[INFRA_RETRY_HEADER]
                await dead.ack()
            else:
                await worker.run(webhook)
                assert webhook.is_set()
    finally:
        await publisher.aclose()
        if scenario == "publisher_outage":
            await retry_queue.bind(retry_exchange, RETRY_RK)
    assert gateway_calls == {"invalid_header": [], "publisher_outage": [1], "same_attempt": [1, 1]}[scenario]
    assert fallback_waits == ([8.0] if scenario == "publisher_outage" else [])
    incoming = await channel.get_queue(PAYMENTS_NEW_QUEUE.name)
    assert await incoming.get(fail=False, timeout=2) is None
    async with session_factory() as session:
        payment = await session.get(Payment, payment_id)
        assert payment is not None
        assert payment.status is (PaymentStatus.SUCCEEDED if scenario == "same_attempt" else PaymentStatus.PENDING)
        assert payment.attempts == (1 if scenario == "same_attempt" else 0)


async def test_retry_publisher_does_not_confirm_unroutable_same_id(rabbit, channel) -> None:
    retry_queue = await channel.get_queue(RETRY_QUEUE.name)
    exchange = await channel.get_exchange(RETRY_EXCHANGE.name)
    event = PaymentCreatedEvent(payment_id=uuid4())
    publisher = PaymentEventPublisher(rabbit)
    await retry_queue.unbind(exchange, RETRY_RK)
    try:
        async with asyncio.timeout(12):
            results = await asyncio.gather(
                publisher.publish_retry(event, count=1, delay=0),
                publisher.publish_retry(event, count=1, delay=0),
                return_exceptions=True,
            )
            assert all(isinstance(result, RetryPublicationError) for result in results)
            await retry_queue.bind(exchange, RETRY_RK)
            await publisher.publish_retry(event, count=1, delay=0)
            delivered = await wait_message(channel, PAYMENTS_NEW_QUEUE.name)
        assert PaymentCreatedEvent.model_validate_json(delivered.body) == event
        assert delivered.headers[INFRA_RETRY_HEADER] == 1
        await delivered.ack()
    finally:
        await publisher.aclose()
        await retry_queue.bind(exchange, RETRY_RK)


async def test_retry_publisher_retires_connection_on_delayed_confirmation(rabbit, channel, monkeypatch) -> None:
    event = PaymentCreatedEvent(payment_id=uuid4())
    publisher = PaymentEventPublisher(rabbit)
    exchange_publish = Exchange.publish
    observed: list[Exchange] = []
    received_confirmation = asyncio.Event()
    allow_late_response = asyncio.Event()

    async def deliver_late(confirmation: object) -> object:
        await allow_late_response.wait()
        return confirmation

    async def publish_with_delayed_response(exchange, *args, **kwargs):
        observed.append(exchange)
        confirmation = await exchange_publish(exchange, *args, **kwargs)
        if len(observed) == 1:
            received_confirmation.set()
            response = tasks.create_task(deliver_late(confirmation))
            return await asyncio.shield(response)
        return confirmation

    monkeypatch.setattr(Exchange, "publish", publish_with_delayed_response)
    try:
        async with asyncio.timeout(15), asyncio.TaskGroup() as tasks:
            try:
                with pytest.raises(RetryPublicationError):
                    await publisher.publish_retry(event, count=1, delay=0)
                assert received_confirmation.is_set()
                assert observed[0].channel.is_closed
                await publisher.publish_retry(event, count=1, delay=0)
                assert observed[1].channel is not observed[0].channel
            finally:
                allow_late_response.set()
        queue = await channel.get_queue(PAYMENTS_NEW_QUEUE.name)
        for _ in range(2):
            delivered = await queue.get(timeout=2)
            assert delivered.message_id == str(event.event_id)
            await delivered.ack()
    finally:
        await publisher.aclose()


async def test_consumer_connection_close_redelivers_before_ack(rabbit, channel, session_factory, monkeypatch) -> None:
    async with session_factory() as session:
        payment_id = (
            await PaymentService(session).create(
                PaymentCreate(
                    amount="10.00",
                    currency="EUR",
                    webhook_url="http://receiver.test/hook",
                ),
                str(uuid4()),
            )
        ).payment.id

    gateway_entered = asyncio.Event()
    gateway_cancelled = asyncio.Event()
    gateway_blocker = asyncio.Event()
    webhook_seen = asyncio.Event()
    first_task: asyncio.Task[object] | None = None
    calls: list[int] = []

    class Gateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            nonlocal first_task
            calls.append(payment.attempts)
            if len(calls) == 1:
                first_task = asyncio.current_task()
                gateway_entered.set()
                try:
                    await gateway_blocker.wait()
                finally:
                    gateway_cancelled.set()
            return ChargeResult(True, "controlled success")

    def webhook(request: httpx.Request) -> httpx.Response:
        webhook_seen.set()
        return httpx.Response(200)

    event = PaymentCreatedEvent(payment_id=payment_id)
    gateway = Gateway(GatewaySettings(min_delay=0, max_delay=0))
    monkeypatch.setattr("app.db.session.ConsumerSessionFactory", session_factory)
    monkeypatch.setattr(handlers, "get_gateway", lambda: gateway)
    publisher = PaymentEventPublisher(rabbit)
    monkeypatch.setattr(handlers, "publisher", publisher)
    try:
        async with asyncio.timeout(12), httpx.AsyncClient(transport=httpx.MockTransport(webhook)) as client:
            notifier = WebhookNotifier(client.post, WebhookSettings())
            worker = WebhookWorker(session_factory, notifier, WebhookWorkerSettings())
            first_broker = RabbitBroker(rabbit)
            first_broker.include_router(handlers.router)
            async with first_broker:
                await first_broker.start()
                try:
                    await first_broker.publish(event, exchange=PAYMENTS_EXCHANGE, routing_key=PAYMENTS_NEW_RK)
                    await gateway_entered.wait()
                    connection = await first_broker.connect()
                    assert first_task is not None
                    first_task.cancel()
                    await gateway_cancelled.wait()
                    await connection.close()
                finally:
                    gateway_blocker.set()

            redelivered = await wait_message(channel, PAYMENTS_NEW_QUEUE.name)
            assert redelivered.redelivered is True
            assert PaymentCreatedEvent.model_validate_json(redelivered.body) == event
            await redelivered.nack(requeue=True)

            second_broker = RabbitBroker(rabbit)
            second_broker.include_router(handlers.router)
            async with second_broker:
                await second_broker.start()
                await worker.run(webhook_seen)
                assert webhook_seen.is_set()
    finally:
        await publisher.aclose()
    assert calls == [1, 1]
    incoming = await channel.get_queue(PAYMENTS_NEW_QUEUE.name)
    assert await incoming.get(fail=False, timeout=2) is None
    async with session_factory() as session:
        payment = await session.get(Payment, payment_id)
        assert payment is not None
        assert payment.status is PaymentStatus.SUCCEEDED
        assert payment.attempts == 1


async def test_consumer_concurrent_logical_attempts(rabbit, channel, session_factory, monkeypatch) -> None:
    async with session_factory() as session:
        payment_id = (
            await PaymentService(session).create(
                PaymentCreate(
                    amount="10.00",
                    currency="EUR",
                    webhook_url="http://receiver.test/hook",
                ),
                str(uuid4()),
            )
        ).payment.id

    calls: list[int] = []
    completed: list[int] = []
    first_gateway = asyncio.Event()
    release_first = asyncio.Event()
    all_deliveries_processed = asyncio.Event()
    webhook_calls: list[str] = []

    class Gateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            calls.append(payment.attempts)
            if payment.attempts == 1:
                first_gateway.set()
                await release_first.wait()
                raise GatewayUnavailable("controlled technical failure")
            return ChargeResult(True, "controlled success")

    class ObservedProcessor(PaymentProcessor):
        async def handle(self, event: PaymentCreatedEvent) -> bool:
            try:
                return await super().handle(event)
            finally:
                completed.append(event.attempt)
                if len(completed) == 3:
                    all_deliveries_processed.set()

    def webhook(request: httpx.Request) -> httpx.Response:
        webhook_calls.append(request.headers["X-Payment-Id"])
        return httpx.Response(200)

    gateway = Gateway(GatewaySettings(min_delay=0, max_delay=0))
    monkeypatch.setattr("app.db.session.ConsumerSessionFactory", session_factory)
    monkeypatch.setattr(handlers, "PaymentProcessor", ObservedProcessor)
    monkeypatch.setattr(handlers, "get_gateway", lambda: gateway)
    publisher = PaymentEventPublisher(rabbit)
    monkeypatch.setattr(handlers, "publisher", publisher)
    broker = RabbitBroker(rabbit)
    broker.include_router(handlers.router)
    event = PaymentCreatedEvent(payment_id=payment_id)
    try:
        async with (
            asyncio.timeout(12),
            session_factory() as observer,
            httpx.AsyncClient(transport=httpx.MockTransport(webhook)) as client,
            broker,
        ):
            notifier = WebhookNotifier(client.post, WebhookSettings())
            worker = WebhookWorker(session_factory, notifier, WebhookWorkerSettings())
            await broker.start()
            try:
                await broker.publish(event, exchange=PAYMENTS_EXCHANGE, routing_key=PAYMENTS_NEW_RK)
                await first_gateway.wait()
                await broker.publish(
                    event.model_copy(update={"attempt": 2}),
                    exchange=PAYMENTS_EXCHANGE,
                    routing_key=PAYMENTS_NEW_RK,
                )
                while True:
                    blocked = await observer.scalar(
                        text(
                            "SELECT EXISTS (SELECT FROM pg_stat_activity "
                            "WHERE datname = current_database() AND wait_event_type = 'Lock' "
                            "AND query LIKE '%FOR UPDATE%' AND pid <> pg_backend_pid())"
                        )
                    )
                    await observer.rollback()
                    if blocked:
                        break
                    await asyncio.sleep(0.01)
                assert calls == [1]
            finally:
                release_first.set()
            await all_deliveries_processed.wait()
            assert await worker.run_once()
            assert not await worker.run_once()
    finally:
        await publisher.aclose()
    assert sorted(completed) == [1, 2, 2]
    assert calls == [1, 2]
    assert webhook_calls == [str(payment_id)]
    incoming = await channel.get_queue(PAYMENTS_NEW_QUEUE.name)
    assert await incoming.get(fail=False, timeout=2) is None
    async with session_factory() as session:
        payment = await session.get(Payment, payment_id)
        assert payment is not None
        assert payment.status is PaymentStatus.SUCCEEDED
        assert payment.attempts == 2


async def test_outbox_relay_publishes_and_marks(rabbit, channel, session_factory, monkeypatch):
    async with session_factory() as session:
        result = await PaymentService(session).create(
            PaymentCreate(
                amount="10.00",
                currency="EUR",
                metadata={},
                webhook_url="http://receiver.test/hook",
            ),
            "relay-1",
        )
        payment_id = result.payment.id

    test_broker = RabbitBroker(rabbit)
    async with test_broker:
        monkeypatch.setattr("app.outbox_worker.broker", test_broker)
        from app.outbox_worker import publish_batch

        assert await publish_batch() == 1

    async with asyncio.timeout(8):
        message = await wait_message(channel, PAYMENTS_NEW_QUEUE.name)
    assert json.loads(message.body)["payment_id"] == str(payment_id)
    await message.ack()

    async with session_factory() as session:
        row = await session.scalar(select(Outbox).where(Outbox.payment_id == payment_id))
        assert row.status is OutboxStatus.PUBLISHED
        assert row.published_at is not None


async def test_relay_keeps_event_when_broker_down(rabbit, session_factory, monkeypatch) -> None:
    async with session_factory() as session:
        result = await PaymentService(session).create(
            PaymentCreate(
                amount="10.00",
                currency="USD",
                metadata={},
                webhook_url="http://receiver.test/hook",
            ),
            "relay-down",
        )
        payment_id = result.payment.id

    class Broken:
        async def publish(self, *a, **kw):
            raise ConnectionError("broker unavailable")

    monkeypatch.setattr("app.outbox_worker.broker", Broken())

    assert await publish_batch() == 1

    async with session_factory() as session:
        row = await session.scalar(select(Outbox).where(Outbox.payment_id == payment_id))
        assert row.status is OutboxStatus.PENDING
        assert row.attempts == 1
        assert row.last_error
