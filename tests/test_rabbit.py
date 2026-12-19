import asyncio
import json
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock
from urllib.parse import urlparse
from uuid import uuid4

import aio_pika
import httpx
import pytest
from aio_pika.abc import HeadersType
from aio_pika.exchange import Exchange
from faststream.exceptions import AckMessage
from faststream.rabbit import RabbitBroker
from faststream.rabbit.message import RabbitMessage
from sqlalchemy import event as sa_event
from sqlalchemy import select, text
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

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
from app.db.models import Outbox, OutboxStatus, Payment, PaymentStatus, WebhookDelivery
from app.outbox_worker import publish_batch
from app.repositories.webhook_deliveries import enqueue_delivery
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


@pytest.mark.parametrize(
    ("fault", "consumed"), [(RuntimeError, 1), (AckMessage, 1), (ArgumentError, 1), (RuntimeError, 3)]
)
async def test_post_charge_failure_handoff(rabbit, channel, session_factory, monkeypatch, caplog, fault, consumed):
    from app.services import processing

    async with session_factory() as session:
        payment_id = (
            await PaymentService(session).create(
                PaymentCreate(amount="10.00", currency="EUR", webhook_url="http://receiver.test/hook"),
                str(uuid4()),
            )
        ).payment.id
    event = PaymentCreatedEvent(payment_id=payment_id)
    calls = []
    actions: list[str | tuple[bool, int, float]] = []
    first = asyncio.Event()
    release = asyncio.Event()
    done = asyncio.Event()

    class Gateway(PaymentGatewayEmulator):
        async def charge(self, payment):
            calls.append(payment.attempts)
            return ChargeResult(True, "controlled")

    def fail_once(*args):
        if len(calls) == 1:
            raise fault() if fault is AckMessage else fault("private-sentinel")
        enqueue_delivery(*args)

    class Publisher(PaymentEventPublisher):
        async def publish_retry(self, retry, *, count, delay):
            actions.append((retry == event, count, delay))
            first.set()
            await asyncio.wait_for(release.wait(), 10)
            await super().publish_retry(retry, count=count, delay=delay)
            actions.append("confirmed")

    def observe(method: Callable[..., Awaitable[None]]) -> Callable[..., Awaitable[None]]:
        async def settle(message: RabbitMessage, **kwargs: Any) -> None:
            await method(message, **kwargs)
            actions.append(method.__name__)
            first.set()
            if len(calls) == 2:
                done.set()

        return settle

    for method in (RabbitMessage.ack, RabbitMessage.reject):
        monkeypatch.setattr(RabbitMessage, method.__name__, observe(method))
    monkeypatch.setattr(processing, "enqueue_delivery", fail_once)
    monkeypatch.setattr("app.db.session.ConsumerSessionFactory", session_factory)
    monkeypatch.setattr(handlers, "get_gateway", lambda: Gateway(GatewaySettings()))
    publisher = Publisher(rabbit)
    monkeypatch.setattr(handlers, "publisher", publisher)
    broker = RabbitBroker(rabbit)
    broker.include_router(handlers.router)
    try:
        async with asyncio.timeout(30), broker:
            await broker.start()
            await broker.publish(
                event,
                exchange=PAYMENTS_EXCHANGE,
                routing_key=PAYMENTS_NEW_RK,
                persist=True,
                headers={INFRA_RETRY_HEADER: consumed},
            )
            await first.wait()
            async with session_factory() as observer:
                payment = await observer.get(Payment, payment_id, with_for_update=True)
                assert (payment.status, payment.attempts) == (PaymentStatus.PENDING, 0)
                assert await observer.get(WebhookDelivery, payment_id) is None
            release.set()
            if consumed == 3:
                assert actions == ["reject"]
                dead = await wait_message(channel, DLQ.name)
                assert PaymentCreatedEvent.model_validate_json(dead.body) == event
                assert dead.headers[INFRA_RETRY_HEADER] == 3
                assert dead.headers["x-death"][0]["reason"] == "rejected"
                await dead.ack()
            else:
                assert actions == [(True, 2, 4)]
                await done.wait()
    finally:
        await publisher.aclose()
    if consumed == 3:
        assert calls == [1]
        assert actions == ["reject"]
    else:
        assert actions == [(True, 2, 4), "confirmed", "ack", "ack"]
        assert calls == [1, 1]
    assert "private-sentinel" not in caplog.text
    async with session_factory() as observer:
        payment = await observer.get(Payment, payment_id)
        if consumed == 3:
            assert (payment.status, payment.attempts) == (PaymentStatus.PENDING, 0)
            assert await observer.get(WebhookDelivery, payment_id) is None
        else:
            assert (payment.status, payment.attempts) == (PaymentStatus.SUCCEEDED, 1)
            assert await observer.get(WebhookDelivery, payment_id) is not None
    for queue in (PAYMENTS_NEW_QUEUE, RETRY_QUEUE, DLQ):
        assert await (await channel.get_queue(queue.name)).get(fail=False, timeout=2) is None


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


@pytest.mark.parametrize("committed", [False, True])
async def test_double_cleanup_channel_redelivery(
    rabbit, rabbit_container, channel, session_factory, monkeypatch, caplog, committed
) -> None:
    async with session_factory() as session:
        payment_id = (
            await PaymentService(session).create(
                PaymentCreate(amount="10.00", currency="EUR", webhook_url="http://receiver.test/hook"),
                str(uuid4()),
            )
        ).payment.id
    event = PaymentCreatedEvent(payment_id=payment_id)
    message_id = str(uuid4())
    calls: list[int] = []
    failures: list[str] = []
    settlements: list[str] = []
    cleanup_attempted = asyncio.Event()
    recovered = asyncio.Event()
    # Alembic's fileConfig disables application loggers in this test process.
    monkeypatch.setattr(handlers.logger, "disabled", False)
    publish = AsyncMock()
    monkeypatch.setattr(handlers.publisher, "publish_retry", publish)

    class Gateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            calls.append(payment.attempts)
            if not committed and len(calls) == 1:
                failures.append("charge")
                raise RuntimeError("private-charge")
            return ChargeResult(True, "controlled")

    @asynccontextmanager
    async def consumer_session():
        async with session_factory() as owner:
            if not failures:
                commit = owner.commit

                async def lose_reply() -> None:
                    await commit()
                    failures.append("commit")
                    raise RuntimeError("private-commit")

                async def fail_rollback() -> None:
                    failures.append("rollback")
                    raise RuntimeError("private-rollback")

                async def fail_invalidate() -> None:
                    failures.append("invalidate")
                    cleanup_attempted.set()
                    raise RuntimeError("private-invalidate")

                if committed:
                    monkeypatch.setattr(owner, "commit", lose_reply)
                monkeypatch.setattr(owner, "rollback", fail_rollback)
                monkeypatch.setattr(owner, "invalidate", fail_invalidate)
            yield owner

    def observe(method: Callable[..., Awaitable[None]]) -> Callable[..., Awaitable[None]]:
        async def settle(message: RabbitMessage, **kwargs: Any) -> None:
            await method(message, **kwargs)
            settlements.append(method.__name__)
            recovered.set()

        return settle

    for method in (RabbitMessage.ack, RabbitMessage.nack, RabbitMessage.reject):
        monkeypatch.setattr(RabbitMessage, method.__name__, observe(method))
    monkeypatch.setattr(handlers, "get_gateway", lambda: Gateway(GatewaySettings()))
    monkeypatch.setattr("app.db.session.ConsumerSessionFactory", consumer_session)
    broker = RabbitBroker(rabbit)
    broker.include_router(handlers.router)
    parsed = urlparse(rabbit)
    port = rabbit_container.get_exposed_port(15672)
    url = f"http://{parsed.hostname}:{port}/api/queues/%2F/{PAYMENTS_NEW_QUEUE.name}"
    assert parsed.username and parsed.password
    async with asyncio.timeout(45):
        async with broker:
            await broker.start()
            subscriber = broker.subscribers[0]
            assert hasattr(subscriber, "channel")
            consumer_channel = await broker.config.channel_manager.get_channel(subscriber.channel)
            await broker.publish(
                event,
                exchange=PAYMENTS_EXCHANGE,
                routing_key=PAYMENTS_NEW_RK,
                message_id=message_id,
                headers={INFRA_RETRY_HEADER: 2},
                persist=True,
            )
            await cleanup_attempted.wait()
            async with httpx.AsyncClient(trust_env=False, auth=(parsed.username, parsed.password)) as client:
                while True:
                    response = await client.get(url)
                    response.raise_for_status()
                    state = response.json()
                    if settlements or (state.get("messages_unacknowledged") == 1 and state.get("messages_ready") == 0):
                        break
                    await asyncio.sleep(0.2)
            assert failures == (
                ["commit", "rollback", "rollback", "invalidate"] if committed else ["charge", "rollback", "invalidate"]
            )
            assert not consumer_channel.is_closed
            publish.assert_not_awaited()
            assert not settlements
            assert "cleanup_failed" in caplog.text
            assert "private-" not in caplog.text
            assert calls == [1]
            async with session_factory() as observer:
                stored = await observer.get(Payment, payment_id, with_for_update=True)
                assert stored.status is (PaymentStatus.SUCCEEDED if committed else PaymentStatus.PENDING)
                assert stored.attempts == int(committed)
                assert (await observer.get(WebhookDelivery, payment_id) is not None) is committed
            await consumer_channel.close()
            redelivery = await wait_message(channel, PAYMENTS_NEW_QUEUE.name)
            assert redelivery.redelivered and redelivery.message_id == message_id
            assert redelivery.headers[INFRA_RETRY_HEADER] == 2
            assert PaymentCreatedEvent.model_validate_json(redelivery.body) == event
            await redelivery.nack(requeue=True)  # Test observer releases the verified copy.
        second = RabbitBroker(rabbit)
        second.include_router(handlers.router)
        async with second:
            await second.start()
            await recovered.wait()
        assert settlements == ["ack"]
        publish.assert_not_awaited()
        assert calls == ([1] if committed else [1, 1])
        async with session_factory() as observer:
            stored = await observer.get(Payment, payment_id)
            assert (stored.status, stored.attempts) == (PaymentStatus.SUCCEEDED, 1)
            assert await observer.get(WebhookDelivery, payment_id) is not None
        for queue in (PAYMENTS_NEW_QUEUE, RETRY_QUEUE, DLQ):
            assert await (await channel.get_queue(queue.name)).get(fail=False, timeout=2) is None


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


async def _create_relay_event(session_factory: async_sessionmaker[AsyncSession]) -> Outbox:
    async with session_factory() as session:
        data = PaymentCreate(amount="10.00", currency="EUR", metadata={}, webhook_url="http://receiver.test/hook")
        result = await PaymentService(session).create(data, str(uuid4()))
        row = await session.scalar(select(Outbox).where(Outbox.payment_id == result.payment.id))
        assert row is not None
        assert row.status == OutboxStatus.PENDING and row.attempts == 0
        assert not row.publication_uncertain and row.redrive_generation == 0
        return row


async def _relay_state(session_factory: async_sessionmaker[AsyncSession], original: Outbox) -> Outbox:
    async with session_factory() as observer:
        row = await observer.get(Outbox, original.id)
        assert row and row.payload == original.payload and row.payment_id == original.payment_id
        assert row.routing_key == original.routing_key and row.event_type == original.event_type
        payment = await observer.get(Payment, row.payment_id)
        assert payment and payment.status == PaymentStatus.PENDING and payment.attempts == 0
        assert await observer.get(WebhookDelivery, row.payment_id) is None
        return row


async def _observe_relay_message(queue, original: Outbox) -> None:
    async with asyncio.timeout(8):
        message = await queue.get(fail=False)
        assert message is not None
        assert not message.redelivered
        assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT
        assert message.routing_key == original.routing_key == PAYMENTS_NEW_RK
        assert message.message_id == str(original.id)
        assert json.loads(message.body) == original.payload
        assert original.payload["attempt"] == 1
        await message.ack()
        assert await queue.get(fail=False) is None


async def test_relay_uncertain_send_redrive(rabbit, channel, session_factory, monkeypatch) -> None:
    from app.db.models import OutboxRedrive
    from scripts.outbox_admin import execute

    async with asyncio.timeout(30), RabbitBroker(rabbit) as broker:
        original = await _create_relay_event(session_factory)
        monkeypatch.setattr(settings, "outbox", settings.outbox.model_copy(update={"max_failures": 1}))
        monkeypatch.setattr("app.outbox_worker.broker", broker)
        queue = await channel.get_queue(PAYMENTS_NEW_QUEUE.name)
        real_publish = broker.publish

        async def lose_return(*args, **kwargs):
            await real_publish(*args, **kwargs)
            raise ConnectionError("controlled failure after publish")

        with monkeypatch.context() as patch:
            patch.setattr(broker, "publish", lose_return)
            assert await publish_batch() == 1
        await _observe_relay_message(queue, original)
        parked = await _relay_state(session_factory, original)
        assert parked.status == OutboxStatus.QUARANTINED and parked.attempts == 1
        assert parked.publication_uncertain and parked.published_at is None
        assert await publish_batch() == 0
        request_id = uuid4()
        args = [
            "redrive",
            "--outbox-id",
            str(original.id),
            "--generation",
            "0",
            "--request-id",
            str(request_id),
            "--reason",
            "manual_reconciliation",
            "--ack-possible-duplicate",
        ]
        assert await execute(args, session_factory) == 0
        assert await queue.get(fail=False) is None
        reset = await _relay_state(session_factory, original)
        assert reset.status == OutboxStatus.PENDING and reset.attempts == 0
        assert reset.redrive_generation == 1 and reset.publication_uncertain
        async with session_factory() as observer:
            receipt = await observer.get(OutboxRedrive, request_id)
            assert receipt and receipt.publication_uncertain and receipt.failure_count == 1
            assert receipt.outbox_id == original.id and str(receipt.event_id) == original.payload["event_id"]
            postgres = await observer.scalar(text("SHOW server_version"))
        assert await publish_batch() == 1
        await _observe_relay_message(queue, original)
        final = await _relay_state(session_factory, original)
        assert final.status == OutboxStatus.PUBLISHED and final.published_at is not None
        assert final.redrive_generation == 1 and final.attempts == 0 and final.publication_uncertain
        version = (await channel.get_underlay_channel()).connection.server_properties["version"]
        print(f"RabbitMQ {version}, PostgreSQL {postgres}, uncertainty and redrive: 2 matching fresh deliveries")


@pytest.mark.parametrize("hook", ["after_flush_postexec", "after_commit"])
async def test_relay_send_commit_window(rabbit, channel, session_factory, monkeypatch, hook) -> None:
    async with asyncio.timeout(30), RabbitBroker(rabbit) as broker:
        original = await _create_relay_event(session_factory)
        monkeypatch.setattr("app.outbox_worker.broker", broker)
        queue = await channel.get_queue(PAYMENTS_NEW_QUEUE.name)

        def inject(*args):
            raise RuntimeError("controlled relay transaction failure")

        # Fail after the UPDATE but before COMMIT, or hide a real COMMIT from the relay.
        with monkeypatch.context() as patch:
            owner = session_factory()
            sa_event.listen(owner.sync_session, hook, inject)
            patch.setattr("app.outbox_worker.SessionFactory", lambda: owner)
            with pytest.raises(RuntimeError, match="controlled relay transaction failure"):
                await publish_batch()
        await _observe_relay_message(queue, original)
        stored = await _relay_state(session_factory, original)
        assert stored.attempts == stored.redrive_generation == 0
        if hook == "after_commit":
            assert stored.status == OutboxStatus.PUBLISHED and stored.published_at is not None
            assert await publish_batch() == 0
            assert await queue.get(fail=False) is None
            print("Lost commit reply: 1 delivery, no repeated send")
        else:
            assert stored.status == OutboxStatus.PENDING and stored.published_at is None
            assert await publish_batch() == 1
            await _observe_relay_message(queue, original)
            print("Rollback after publication: 2 matching fresh deliveries")
        final = await _relay_state(session_factory, original)
        assert final.status == OutboxStatus.PUBLISHED and final.published_at is not None
        assert final.attempts == final.redrive_generation == 0
