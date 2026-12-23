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

from app import outbox_worker as relay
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

    async def broken(*args, **kwargs):
        raise ConnectionError("broker unavailable")

    monkeypatch.setattr(RabbitBroker, "publish", broken)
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


async def test_relay_unroutable_is_retryable(rabbit, channel, session_factory, monkeypatch):
    from datetime import UTC, datetime

    from aiormq.abc import DeliveredMessage
    from pamqp.commands import Basic

    from app.repositories.outbox import OutboxRepository

    async with asyncio.timeout(30):
        original = await _create_relay_event(session_factory)
        queue = await channel.get_queue(PAYMENTS_NEW_QUEUE.name)
        exchange = await channel.get_exchange(PAYMENTS_EXCHANGE.name)

        publish = RabbitBroker.publish
        results: list[object] = []

        async def observe(*args, **kwargs):
            result = await publish(*args, **kwargs)
            results.append(result)
            return result

        monkeypatch.setattr(RabbitBroker, "publish", observe)
        await queue.unbind(exchange, routing_key=original.routing_key)
        try:
            start = datetime.now(UTC)
            assert await publish_batch() == 1
            end = datetime.now(UTC)
            assert await queue.get(fail=False, timeout=3) is None
            (result,) = results
            assert type(result) is DeliveredMessage
            frame = result.delivery
            assert type(frame) is Basic.Return and frame.reply_code == 312
            assert result.header.properties.message_id == str(original.id)
            assert (frame.exchange, frame.routing_key) == (exchange.name, original.routing_key)
            row = await _relay_state(session_factory, original)
            async with session_factory() as s:
                assert await s.scalar(text("select version_num from alembic_version")) == "0004_outbox_quarantine"
                await s.execute(text("update outbox set available_at = now() where id = :id"), {"id": row.id})
                eligible = await OutboxRepository(s).lock_pending(1, settings.outbox.max_failures)
            print(
                f"Return 312, deliveries=0, status={row.status.value}, attempts={row.attempts}, "
                f"published_at={row.published_at}, error={row.last_error}, uncertain={row.publication_uncertain}, "
                f"payment=pending/0, eligible_when_due={len(eligible)}"
            )
            assert (row.status, row.attempts) == (OutboxStatus.PENDING, 1)
            assert row.published_at is None and row.last_error == "publish_failed"
            assert not row.publication_uncertain and row.quarantined_at is None
            delay = timedelta(seconds=min(settings.outbox.base_delay, settings.outbox.max_delay))
            assert start + delay <= row.available_at <= end + delay
            assert [r.id for r in eligible] == [original.id]
        finally:
            await queue.bind(exchange, routing_key=original.routing_key)


async def test_relay_uncertain_send_redrive(rabbit, channel, session_factory, monkeypatch) -> None:
    from app.db.models import OutboxRedrive
    from scripts.outbox_admin import execute

    async with asyncio.timeout(30):
        original = await _create_relay_event(session_factory)
        monkeypatch.setattr(settings, "outbox", settings.outbox.model_copy(update={"max_failures": 1}))

        queue = await channel.get_queue(PAYMENTS_NEW_QUEUE.name)
        real_publish = RabbitBroker.publish

        async def lose_return(*args, **kwargs):
            await real_publish(*args, **kwargs)
            raise ConnectionError("controlled failure after publish")

        with monkeypatch.context() as patch:
            patch.setattr(RabbitBroker, "publish", lose_return)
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
    async with asyncio.timeout(30):
        original = await _create_relay_event(session_factory)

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


async def _due(factory: async_sessionmaker[AsyncSession], original: Outbox) -> None:
    async with factory.begin() as s:
        await s.execute(text("update outbox set available_at = now() where id = :id"), {"id": original.id})


@pytest.mark.parametrize("hook", ["after_flush_postexec", "after_commit"])
async def test_relay_return_commit_window(channel, session_factory, monkeypatch, relay_calls, hook):
    async with asyncio.timeout(30):
        original = await _create_relay_event(session_factory)
        queue = await channel.get_queue(PAYMENTS_NEW_RK)
        exchange = await channel.get_exchange(PAYMENTS_EXCHANGE.name)

        def inject(*args):
            raise RuntimeError("controlled return commit failure")

        await queue.unbind(exchange, routing_key=PAYMENTS_NEW_RK)
        try:
            with monkeypatch.context() as patch:
                session = session_factory()
                sa_event.listen(session.sync_session, hook, inject)
                patch.setattr(relay, "SessionFactory", lambda: session)
                with pytest.raises(RuntimeError, match="controlled return commit failure"):
                    await publish_batch()
            stored = await _relay_state(session_factory, original)
            committed = hook == "after_commit"
            assert stored.attempts == int(committed)
            if committed:
                assert stored.last_error == "publish_failed" and stored.available_at > original.available_at
                async with session_factory.begin() as s:
                    await s.execute(
                        text("update outbox set available_at = now() + interval '1 day' where id=:id"),
                        {"id": original.id},
                    )
            else:
                assert stored.last_error is None and stored.available_at == original.available_at
            assert await publish_batch() == int(not committed)
            assert await queue.get(fail=False) is None
            final = await _relay_state(session_factory, original)
            assert final.status == OutboxStatus.PENDING and final.attempts == 1
            assert final.last_error == "publish_failed" and not final.publication_uncertain
            assert final.published_at is None
            _assert_identity(relay_calls, original, 1 + int(not committed))
            print(f"real return plus injected {hook}, durable P1 sticky=false deliveries=0")
        finally:
            await queue.bind(exchange, routing_key=PAYMENTS_NEW_RK)


@pytest.fixture
def relay_calls(monkeypatch, rabbit):
    # Instrument the public boundary without substituting a result or a connection.
    calls: list[Any] = []
    publish = RabbitBroker.publish

    async def record(broker, event, **options):
        connection = await broker.connect()
        entry = (broker, connection, event, options)
        calls.append(entry)
        return await publish(broker, event, **options)

    monkeypatch.setattr(RabbitBroker, "publish", record)
    yield calls
    assert all(connection.is_closed for _, connection, _, _ in calls)
    print(f"relay calls={len(calls)}, owners={len({id(c[0]) for c in calls})}, all closed")


def _assert_identity(calls: list[Any], original: Outbox, count: int) -> None:
    assert len(calls) == count
    for _, _, event, options in calls:
        assert options["persist"] is True and options["mandatory"] is True
        assert options["message_id"] == str(original.id)
        assert options["routing_key"] == original.routing_key
        assert options["exchange"].name == PAYMENTS_EXCHANGE.name
        assert event.model_dump(mode="json") == original.payload


@pytest.mark.parametrize(("limit", "uncertain"), [(1, False), (20, False), (100, False), (1, True)])
async def test_relay_return_budget_and_redrive(channel, session_factory, monkeypatch, relay_calls, limit, uncertain):
    from app.db.models import OutboxRedrive
    from scripts.outbox_admin import execute

    monkeypatch.setattr(settings, "outbox", settings.outbox.model_copy(update={"max_failures": limit}))
    async with asyncio.timeout(180), relay.Publisher() as owner:
        original = await _create_relay_event(session_factory)
        if uncertain:
            async with session_factory.begin() as s:
                await s.execute(text("update outbox set publication_uncertain=true where id=:id"), {"id": original.id})
        queue = await channel.get_queue(PAYMENTS_NEW_RK)
        exchange = await channel.get_exchange(PAYMENTS_EXCHANGE.name)
        await queue.unbind(exchange, routing_key=PAYMENTS_NEW_RK)
        try:
            for k in range(1, limit + 1):
                await _due(session_factory, original)
                assert await publish_batch(owner) == 1
                row = await _relay_state(session_factory, original)
                assert row.attempts == k and row.last_error == "publish_failed" and row.published_at is None
                assert row.publication_uncertain is uncertain
                if k < limit:
                    assert row.status == OutboxStatus.PENDING and row.quarantined_at is None
                else:
                    assert row.status == OutboxStatus.QUARANTINED and row.quarantined_at is not None
                    assert row.quarantine_reason == "publish_failed"
            assert await queue.get(fail=False) is None
        finally:
            await queue.bind(exchange, routing_key=PAYMENTS_NEW_RK)
        assert await publish_batch(owner) == 0
        token = uuid4()
        args = [
            "redrive",
            "--outbox-id",
            str(original.id),
            "--generation",
            "0",
            "--request-id",
            str(token),
            "--reason",
            "broker_restored",
            "--ack-possible-duplicate",
        ]
        if uncertain:
            assert await execute(args, session_factory) == 2
            args[-2] = "manual_reconciliation"
        assert await execute(args, session_factory) == 0
        assert await execute(args, session_factory) == 0
        assert await execute([*args[:-2], "configuration_corrected", args[-1]], session_factory) == 2
        async with session_factory() as s:
            receipt = await s.get(OutboxRedrive, token)
            assert receipt and receipt.failure_count == limit and receipt.publication_uncertain is uncertain
            assert receipt.generation == 0 and receipt.last_failure_code == "publish_failed"
        assert await queue.get(fail=False) is None
        assert await publish_batch(owner) == 1
        await _observe_relay_message(queue, original)
        final = await _relay_state(session_factory, original)
        assert final.status == OutboxStatus.PUBLISHED and final.redrive_generation == 1 and final.attempts == 0
        assert final.publication_uncertain is uncertain and final.last_error is None
        _assert_identity(relay_calls, original, limit + 1)
        assert len({id(c[0]) for c in relay_calls}) == 1
        print(f"real returns={limit}, Q{limit}, CLI replay and conflict, redrive S0 sticky={uncertain}, deliveries=1")


@pytest.mark.parametrize("limit", [1, 20])
async def test_relay_partial_nack(channel, session_factory, monkeypatch, relay_calls, limit):
    from pamqp.commands import Basic

    monkeypatch.setattr(settings, "outbox", settings.outbox.model_copy(update={"max_failures": limit}))
    nack = []
    publish = RabbitBroker.publish

    async def observe(*args, **kwargs):
        try:
            return await publish(*args, **kwargs)
        except aio_pika.exceptions.DeliveryError as exc:
            nack.append(exc.frame)
            raise

    monkeypatch.setattr(RabbitBroker, "publish", observe)
    async with asyncio.timeout(30), relay.Publisher() as owner:
        original = await _create_relay_event(session_factory)
        queue = await channel.get_queue(PAYMENTS_NEW_RK)
        limited = await channel.declare_queue(
            str(uuid4()), durable=True, arguments={"x-max-length": 1, "x-overflow": "reject-publish"}
        )
        try:
            await channel.default_exchange.publish(aio_pika.Message(b"primer"), routing_key=limited.name)
            await limited.bind(PAYMENTS_EXCHANGE.name, routing_key=PAYMENTS_NEW_RK)
            assert await publish_batch(owner) == 1
            assert len(nack) == 1 and type(nack[0]) is Basic.Nack
            assert relay_calls[0][1].is_closed
            await _observe_relay_message(queue, original)
            msg = await limited.get()
            assert msg.body == b"primer"
            await msg.ack()
            assert await limited.get(fail=False) is None
            row = await _relay_state(session_factory, original)
            assert row.status == (OutboxStatus.QUARANTINED if limit == 1 else OutboxStatus.PENDING)
            assert row.last_error == "publish_unknown" and row.attempts == 1 and row.publication_uncertain
            assert row.published_at is None
            _assert_identity(relay_calls, original, 1)
            print(f"real Nack, intended=1 limited=0, {row.status.value}/1 sticky=true, retired")
        finally:
            await limited.delete(if_unused=False, if_empty=False)


async def test_relay_unrelated_binding(channel, session_factory, relay_calls):
    async with asyncio.timeout(30):
        original = await _create_relay_event(session_factory)
        other = await channel.declare_queue(exclusive=True)
        key = "other." + str(uuid4())
        await other.bind(PAYMENTS_EXCHANGE.name, routing_key=key)
        async with session_factory.begin() as s:
            await s.execute(text("update outbox set routing_key=:rk where id=:id"), {"rk": key, "id": original.id})
        original.routing_key = key
        assert await publish_batch() == 1
        queue = await channel.get_queue(PAYMENTS_NEW_RK)
        assert await queue.get(fail=False) is None
        msg = await other.get()
        assert (
            msg.message_id == str(original.id) and json.loads(msg.body) == original.payload and msg.routing_key == key
        )
        await msg.ack()
        assert await other.get(fail=False) is None
        row = await _relay_state(session_factory, original)
        assert row.status == OutboxStatus.PUBLISHED and row.attempts == 0 and not row.publication_uncertain
        _assert_identity(relay_calls, original, 1)
        print("real unexpected binding, intended=0 unrelated=1 S0 sticky=false")


@pytest.mark.parametrize(("prior_returns", "sticky"), [(0, False), (1, False), (0, True)])
async def test_relay_independent_trailing_acks(
    channel, session_factory, monkeypatch, relay_calls, prior_returns, sticky
):
    from aiormq.channel import Channel
    from pamqp.commands import Basic

    first, second, release_first, release_second, handled = (asyncio.Event() for _ in range(5))
    confirm = Channel._on_confirm_frame
    frames = []
    n = 1 + prior_returns
    results: list[Any] = []
    publish = RabbitBroker.publish

    async def observe(*args, **kwargs):
        result = await publish(*args, **kwargs)
        results.append(result)
        return result

    async def barrier(ch, frame):
        frames.append((ch, frame))
        index = len(frames) - prior_returns
        if index in (1, 2):
            (first if index == 1 else second).set()
            await (release_first if index == 1 else release_second).wait()
        await confirm(ch, frame)
        if index == 1:
            handled.set()

    monkeypatch.setattr(Channel, "_on_confirm_frame", barrier)
    monkeypatch.setattr(RabbitBroker, "publish", observe)
    async with asyncio.timeout(90):
        original = await _create_relay_event(session_factory)
        if sticky:
            async with session_factory.begin() as s:
                await s.execute(text("update outbox set publication_uncertain=true where id=:id"), {"id": original.id})
        queue = await channel.get_queue(PAYMENTS_NEW_RK)
        exchange = await channel.get_exchange(PAYMENTS_EXCHANGE.name)
        await queue.unbind(exchange, routing_key=PAYMENTS_NEW_RK)

        async def two_sends() -> None:
            async with relay.Publisher() as owner:
                if prior_returns:
                    assert await publish_batch(owner) == 1
                    await _due(session_factory, original)
                assert await publish_batch(owner) == 1
                await first.wait()
                assert await queue.get(fail=False) is None
                row = await _relay_state(session_factory, original)
                assert row.status == OutboxStatus.PENDING and row.attempts == n and row.publication_uncertain is sticky
                assert row.last_error == "publish_failed" and type(results[0].delivery) is Basic.Return
                await queue.bind(exchange, routing_key=PAYMENTS_NEW_RK)
                await _due(session_factory, original)
                assert await publish_batch(owner) == 1

        async def controls() -> None:
            try:
                async with queue.iterator() as it:
                    msg = await anext(it)
                    assert msg.message_id == str(original.id) and json.loads(msg.body) == original.payload
                    await msg.ack()
                assert len(results) == n and first.is_set()
                # aiormq serializes the frame reader. ACK 2 can only reach its independent
                # gate after the already-held ACK 1 is released and processed.
                release_first.set()
                await handled.wait()
                await second.wait()
                assert len(results) == n and not task.done()
                assert len(frames) == n + 1 and all(c is frames[0][0] for c, _ in frames)
                assert [f.delivery_tag for _, f in frames] == list(range(1, n + 2))
                assert all(type(f) is Basic.Ack for _, f in frames)
                assert not frames[-1][0].confirmations[n + 1].done()
                assert (await _relay_state(session_factory, original)).status == OutboxStatus.PENDING
            finally:
                release_first.set()
                release_second.set()

        try:
            async with asyncio.TaskGroup() as group:
                task = group.create_task(two_sends())
                group.create_task(controls())
        finally:
            release_first.set()
            release_second.set()
            await queue.bind(exchange, routing_key=PAYMENTS_NEW_RK)
        assert len(results) == n + 1 and results[n] is frames[n][1]
        assert await queue.get(fail=False) is None
        row = await _relay_state(session_factory, original)
        assert row.status == OutboxStatus.PUBLISHED and row.attempts == n and row.publication_uncertain is sticky
        _assert_identity(relay_calls, original, n + 1)
        print(f"returns={n} ACK {n} processed ACK {n + 1} pending, S{n} sticky={sticky} deliveries=1")


async def test_relay_cancel_after_delivery(channel, session_factory, monkeypatch, relay_calls):
    from aiormq.channel import Channel

    entered, release, handled, retiring = (asyncio.Event() for _ in range(4))
    confirm = Channel._on_confirm_frame
    stop = RabbitBroker.stop

    async def barrier(ch, frame):
        if not entered.is_set():
            entered.set()
            await release.wait()
            await confirm(ch, frame)
            handled.set()
        else:
            await confirm(ch, frame)

    async def observe_stop(*args, **kwargs):
        retiring.set()
        return await stop(*args, **kwargs)

    monkeypatch.setattr(Channel, "_on_confirm_frame", barrier)
    monkeypatch.setattr(RabbitBroker, "stop", observe_stop)
    async with asyncio.timeout(90):
        original = await _create_relay_event(session_factory)
        queue = await channel.get_queue(PAYMENTS_NEW_RK)
        task = asyncio.create_task(publish_batch())
        try:
            await entered.wait()
            await _observe_relay_message(queue, original)
            task.cancel()
            await retiring.wait()
        finally:
            release.set()
            if not task.done() and not task.cancelling():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        assert task.cancelled() and relay_calls[0][1].is_closed
        await handled.wait()
        row = await _relay_state(session_factory, original)
        assert row.status == OutboxStatus.PENDING and row.attempts == 0 and not row.publication_uncertain
        assert await publish_batch() == 1
        await _observe_relay_message(queue, original)
        _assert_identity(relay_calls, original, 2)
        assert relay_calls[0][1] is not relay_calls[1][1]
        final = await _relay_state(session_factory, original)
        assert final.status == OutboxStatus.PUBLISHED and not final.publication_uncertain and final.attempts == 0
        print("cancel after queue delivery, real ACK delayed until retirement, rollback P0 then S0 deliveries=2")


@pytest.mark.parametrize("phase", ["idle", "active", "missing_exchange"])
async def test_relay_transport_replacement(channel, session_factory, monkeypatch, relay_calls, phase):
    publish = RabbitBroker.publish
    notifications = []

    async def observe(*args, **kwargs):
        result = await publish(*args, **kwargs)
        if phase == "active" and len(relay_calls) == 1:
            await relay_calls[0][1].reconnect()
            notifications.append("active")
        return result

    monkeypatch.setattr(RabbitBroker, "publish", observe)
    async with asyncio.timeout(90), relay.Publisher() as owner:
        original = await _create_relay_event(session_factory)
        queue = await channel.get_queue(PAYMENTS_NEW_RK)
        exchange = await channel.get_exchange(PAYMENTS_EXCHANGE.name)
        if phase == "missing_exchange":
            await exchange.delete(if_unused=False)
        elif phase == "idle":
            await queue.unbind(exchange, routing_key=PAYMENTS_NEW_RK)
        try:
            assert await publish_batch(owner) == 1
            if phase == "idle":
                await relay_calls[0][1].reconnect()
                notifications.append("idle")
        finally:
            if phase == "missing_exchange":
                exchange = await channel.declare_exchange(PAYMENTS_EXCHANGE.name, durable=True)
            await queue.bind(exchange, routing_key=PAYMENTS_NEW_RK)
        if phase == "active":
            await _observe_relay_message(queue, original)
        else:
            assert await queue.get(fail=False) is None
        if phase != "missing_exchange":
            assert notifications == [phase]
        first = await _relay_state(session_factory, original)
        unknown = phase != "idle"
        assert first.status == OutboxStatus.PENDING and first.attempts == 1 and first.publication_uncertain == unknown
        assert first.last_error == ("publish_unknown" if unknown else "publish_failed")
        await _due(session_factory, original)
        assert await publish_batch(owner) == 1
        assert relay_calls[0][1].is_closed and relay_calls[0][0] is not relay_calls[1][0]
        await _observe_relay_message(queue, original)
        _assert_identity(relay_calls, original, 2)
        final = await _relay_state(session_factory, original)
        assert final.status == OutboxStatus.PUBLISHED and final.attempts == 1 and final.publication_uncertain == unknown
        print(f"actual {phase} replacement P1 to S1 sticky={unknown} deliveries={1 + int(phase == 'active')}")


async def test_relay_idle_reconnect_clean_send(channel, session_factory, relay_calls):
    async with asyncio.timeout(90), relay.Publisher() as owner:
        queue = await channel.get_queue(PAYMENTS_NEW_RK)
        prime = await _create_relay_event(session_factory)
        assert await publish_batch(owner) == 1
        await _observe_relay_message(queue, prime)
        await relay_calls[0][1].reconnect()
        original = await _create_relay_event(session_factory)
        assert await publish_batch(owner) == 1
        assert relay_calls[0][1].is_closed and relay_calls[1][1] is not relay_calls[0][1]
        await _observe_relay_message(queue, original)
        _assert_identity(relay_calls[1:], original, 1)
        row = await _relay_state(session_factory, original)
        assert row.status == OutboxStatus.PUBLISHED and row.attempts == 0 and not row.publication_uncertain
        print("idle reconnect after routed primer, fresh owner S0 sticky=false deliveries=1")


async def test_relay_cancel_before_send_real_retry(channel, session_factory, relay_calls, monkeypatch):
    from app.repositories.outbox import OutboxRepository

    entered = asyncio.Event()
    lock = OutboxRepository.lock_pending

    async def hold(*args):
        rows = await lock(*args)
        assert len(rows) == 1
        entered.set()
        await asyncio.Event().wait()

    async with asyncio.timeout(30):
        original = await _create_relay_event(session_factory)
        queue = await channel.get_queue(PAYMENTS_NEW_RK)
        with monkeypatch.context() as patch:
            patch.setattr(OutboxRepository, "lock_pending", hold)
            task = asyncio.create_task(publish_batch())
            try:
                await entered.wait()
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            assert task.cancelled()
        assert not relay_calls and await queue.get(fail=False) is None
        row = await _relay_state(session_factory, original)
        assert row.status == OutboxStatus.PENDING and row.attempts == 0 and not row.publication_uncertain
        assert await publish_batch() == 1
        await _observe_relay_message(queue, original)
        _assert_identity(relay_calls, original, 1)
        row = await _relay_state(session_factory, original)
        assert row.status == OutboxStatus.PUBLISHED and row.attempts == 0 and not row.publication_uncertain
        print("cancel after lock P0 no send, fresh owner S0 deliveries=1")


async def test_relay_old_return_during_fresh_send(channel, session_factory, monkeypatch, relay_calls):
    from aiormq.abc import DeliveredMessage
    from aiormq.channel import Channel
    from pamqp.commands import Basic
    from pamqp.header import ContentHeader

    confirm = Channel._on_confirm_frame
    publish = RabbitBroker.publish
    channels: list[Any] = []
    pending = asyncio.Event()
    release = asyncio.Event()

    async def gate(ch, frame):
        channels.append(ch)
        if len(channels) == 2:
            pending.set()
            await release.wait()
        await confirm(ch, frame)

    async def lose_first(*args, **kwargs):
        result = await publish(*args, **kwargs)
        if len(channels) == 1:
            raise ConnectionError("controlled lost reply")
        return result

    monkeypatch.setattr(Channel, "_on_confirm_frame", gate)
    monkeypatch.setattr(RabbitBroker, "publish", lose_first)
    async with asyncio.timeout(30):
        original = await _create_relay_event(session_factory)
        queue = await channel.get_queue(PAYMENTS_NEW_RK)

        async def send_twice() -> None:
            async with relay.Publisher() as owner:
                assert await publish_batch(owner) == 1
                assert relay_calls[0][1].is_closed
                await _observe_relay_message(queue, original)
                await _due(session_factory, original)
                assert await publish_batch(owner) == 1

        async with asyncio.TaskGroup() as group:
            task = group.create_task(send_twice())
            try:
                await pending.wait()
                old, fresh = channels
                assert fresh is not old and old.is_closed
                # Inject only into the retired reader. The second ACK is real and still gated.
                frame = Basic.Return(reply_code=312, exchange=PAYMENTS_EXCHANGE.name, routing_key=original.routing_key)
                header = ContentHeader(properties=Basic.Properties(message_id=str(original.id)))
                returned = DeliveredMessage(frame, header, b"", old)
                with monkeypatch.context() as patch:
                    patch.setattr(Channel, "_Channel__get_content_header", AsyncMock(return_value=header))
                    patch.setattr(Channel, "_read_content", AsyncMock(return_value=returned))
                    await old._on_return_frame(frame)
                assert not fresh.confirmations[1].done() and not task.done()
                row = await _relay_state(session_factory, original)
                assert row.status == OutboxStatus.PENDING and row.attempts == 1 and row.publication_uncertain
            finally:
                release.set()
        await _observe_relay_message(queue, original)
        _assert_identity(relay_calls, original, 2)
        final = await _relay_state(session_factory, original)
        assert final.status == OutboxStatus.PUBLISHED and final.attempts == 1 and final.publication_uncertain
        print("injected stale return ignored during gated fresh ACK, P1 to S1 sticky=true deliveries=2")


async def test_relay_wire_loss_before_confirmation(channel, session_factory, monkeypatch, relay_calls):
    from aiormq.channel import Channel
    from aiormq.connection import Connection
    from pamqp.commands import Basic

    entered, release = asyncio.Event(), asyncio.Event()
    writers: dict[Any, Any] = {}
    held: list[Any] = []
    failures = []
    writer = vars(Connection)["_Connection__writer"]
    confirm = Channel._on_confirm_frame
    publish = RabbitBroker.publish

    async def capture(connection, stream):
        writers[connection] = stream
        return await writer(connection, stream)

    async def gate(ch, frame):
        if not held:
            held.append((ch, frame))
            entered.set()
            await release.wait()
        await confirm(ch, frame)

    async def observe(*args, **kwargs):
        try:
            return await publish(*args, **kwargs)
        except Exception as exc:
            failures.append(type(exc).__name__)
            raise

    monkeypatch.setattr(Connection, "_Connection__writer", capture)
    monkeypatch.setattr(Channel, "_on_confirm_frame", gate)
    monkeypatch.setattr(RabbitBroker, "publish", observe)
    async with asyncio.timeout(90):
        original = await _create_relay_event(session_factory)
        queue = await channel.get_queue(PAYMENTS_NEW_RK)

        async def interrupt() -> None:
            await entered.wait()
            await _observe_relay_message(queue, original)
            ch, frame = held[0]
            assert type(frame) is Basic.Ack and not ch.confirmations[frame.delivery_tag].done()
            # Abort only the disposable publisher socket while the real ACK is
            # held in the channel reader. Wait for the AMQP connection to fail.
            writers[ch.connection].transport.abort()
            await asyncio.wait([ch.connection.closing])
            release.set()

        try:
            async with relay.Publisher() as owner, asyncio.TaskGroup() as group:
                group.create_task(interrupt())
                assert await publish_batch(owner) == 1
                assert len(failures) == 1 and relay_calls[0][1].is_closed
                first = await _relay_state(session_factory, original)
                assert first.status == OutboxStatus.PENDING and first.attempts == 1 and first.publication_uncertain
                assert first.last_error == "publish_unknown"
                await _due(session_factory, original)
                assert await publish_batch(owner) == 1
                assert relay_calls[0][1] is not relay_calls[1][1]
                await _observe_relay_message(queue, original)
                _assert_identity(relay_calls, original, 2)
                final = await _relay_state(session_factory, original)
                assert final.status == OutboxStatus.PUBLISHED and final.attempts == 1 and final.publication_uncertain
                print(f"socket abort during gated actual ACK {failures[0]}, P1 to S1 sticky=true deliveries=2")
        finally:
            release.set()
