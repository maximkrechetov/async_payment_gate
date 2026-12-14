from __future__ import annotations

import asyncio
import multiprocessing
import os
from collections import Counter, defaultdict
from time import monotonic_ns
from typing import TYPE_CHECKING, NamedTuple
from urllib.parse import unquote, urlsplit
from uuid import uuid4

import aio_pika
import httpx
import pytest
from pamqp.commands import Basic
from sqlalchemy import select
from sqlalchemy.engine import make_url

from app.broker.topology import DLQ, PAYMENTS_EXCHANGE, PAYMENTS_NEW_QUEUE, PAYMENTS_NEW_RK, RETRY_QUEUE
from app.db.models import Payment, PaymentStatus, WebhookStatus
from app.schemas.events import PaymentCreatedEvent
from app.schemas.payments import PaymentCreate
from app.services.payments import PaymentService

if TYPE_CHECKING:
    from multiprocessing.queues import Queue
    from multiprocessing.synchronize import Event


class Sample(NamedTuple):
    worker: int
    kind: str
    timestamp: int
    payment: str
    value: int


def run_observed_consumer(samples: Queue[Sample], stop: Event) -> None:
    from faststream.rabbit.message import RabbitMessage
    from sqlalchemy import event
    from sqlalchemy.engine import Connection
    from sqlalchemy.pool import AsyncAdaptedQueuePool

    from app.broker import handlers
    from app.consumer import app
    from app.core.config import settings
    from app.db.session import consumer_engine
    from app.services.gateway import ChargeResult, PaymentGatewayEmulator
    from app.services.processing import PaymentProcessor
    from app.services.webhook import DeliveryResult, WebhookNotifier

    worker = os.getpid()
    handlers_active = 0
    checked_out = 0
    pool = consumer_engine.sync_engine.pool
    assert isinstance(pool, AsyncAdaptedQueuePool)
    assert pool.size() == settings.postgres.pool_size == 10
    assert settings.postgres.max_overflow == 20

    def record(kind: str, payment: str = "", value: int = 0) -> None:
        samples.put(Sample(worker, kind, monotonic_ns(), payment, value))

    @event.listens_for(consumer_engine.sync_engine, "checkout")
    def checkout(*args: object) -> None:
        nonlocal checked_out
        checked_out += 1
        record("checkout", value=checked_out)

    @event.listens_for(consumer_engine.sync_engine, "checkin")
    def checkin(*args: object) -> None:
        nonlocal checked_out
        checked_out -= 1
        record("checkin", value=checked_out)

    @event.listens_for(consumer_engine.sync_engine, "before_cursor_execute")
    def observe_locked_read_start(connection: Connection, cursor: object, statement: str, *args: object) -> None:
        if statement.rstrip().endswith("FOR UPDATE"):
            connection.info["load_locked_read_start"] = monotonic_ns()

    @event.listens_for(consumer_engine.sync_engine, "after_cursor_execute")
    def observe_locked_read_end(connection: Connection, cursor: object, statement: str, *args: object) -> None:
        started = connection.info.pop("load_locked_read_start", None)
        if started is not None:
            record("locked-read", value=monotonic_ns() - started)

    class ObservedProcessor(PaymentProcessor):
        async def handle(self, delivery: PaymentCreatedEvent) -> bool:
            nonlocal handlers_active
            payment_id = str(delivery.payment_id)
            handlers_active += 1
            record("admit", payment_id, handlers_active)
            try:
                return await super().handle(delivery)
            finally:
                handlers_active -= 1

    class ObservedGateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            payment_id = str(payment.id)
            record("gateway-enter", payment_id)
            try:
                return await super().charge(payment)
            finally:
                record("gateway-exit", payment_id)

    class ObservedWebhook(WebhookNotifier):
        async def send(self, payment: Payment) -> DeliveryResult:
            started = monotonic_ns()
            try:
                return await super().send(payment)
            finally:
                record("webhook", str(payment.id), monotonic_ns() - started)

    original_ack = RabbitMessage.ack

    async def ack(message: RabbitMessage, multiple: bool = False) -> None:
        await original_ack(message, multiple)
        record("ack", str(message.raw_message.message_id))

    async def serve() -> None:
        transport = httpx.MockTransport(lambda _: httpx.Response(200))
        async with httpx.AsyncClient(transport=transport) as client:
            webhook = ObservedWebhook(client, settings.webhook)
            gateway = ObservedGateway(settings.gateway)
            with pytest.MonkeyPatch.context() as instrumentation:
                instrumentation.setattr(handlers, "PaymentProcessor", ObservedProcessor)
                instrumentation.setattr(handlers, "get_webhook_notifier", lambda: webhook)
                instrumentation.setattr(handlers, "get_gateway", lambda: gateway)
                instrumentation.setattr(RabbitMessage, "ack", ack)
                await app.start()
                try:
                    record("ready")
                    await asyncio.to_thread(stop.wait)
                finally:
                    await app.stop()

    asyncio.run(serve())


@pytest.mark.integration
@pytest.mark.parametrize("ordering", ["duplicate-first", "interleaved"])
async def test_healthy_consumer_load(ordering, pg_dsn, rabbit, session_factory, monkeypatch) -> None:
    postgres = make_url(pg_dsn)
    amqp = urlsplit(rabbit)
    child_environment = {
        "POSTGRES_HOST": postgres.host,
        "POSTGRES_PORT": postgres.port,
        "POSTGRES_USER": postgres.username,
        "POSTGRES_PASSWORD": postgres.password,
        "POSTGRES_DB": postgres.database,
        "POSTGRES_POOL_SIZE": 10,
        "POSTGRES_MAX_OVERFLOW": 20,
        "RABBITMQ_HOST": amqp.hostname,
        "RABBITMQ_PORT": amqp.port,
        "RABBITMQ_USER": unquote(amqp.username or ""),
        "RABBITMQ_PASSWORD": unquote(amqp.password or ""),
        "RABBITMQ_VHOST": "/",
        "GATEWAY_MIN_DELAY": 2,
        "GATEWAY_MAX_DELAY": 5,
        "RETRY_MAX_ATTEMPTS": 3,
    }
    for name, value in child_environment.items():
        assert value is not None
        monkeypatch.setenv(name, str(value))

    async with session_factory() as session:
        payment_service = PaymentService(session)
        payment_data = PaymentCreate(
            amount="100.00",
            currency="EUR",
            metadata={"force": "succeed"},
            webhook_url="http://receiver.test/hook",
        )
        events = [
            PaymentCreatedEvent(payment_id=(await payment_service.create(payment_data, str(uuid4()))).payment.id)
            for _ in range(11)
        ]
    duplicate, *independent = events
    if ordering == "duplicate-first":
        deliveries = [duplicate] * 20 + independent
    else:
        deliveries = [delivery for payment in independent for delivery in (duplicate, duplicate, payment)]
    expected_dispositions = Counter(str(delivery.event_id) for delivery in deliveries)

    context = multiprocessing.get_context("spawn")
    samples: Queue[Sample] = context.Queue()
    stop = context.Event()
    consumers = []
    observations: list[Sample] = []
    confirms: dict[str, int] = {}
    sends: dict[str, int] = {}
    try:
        for _ in range(2):
            consumer = context.Process(target=run_observed_consumer, args=(samples, stop))
            consumer.start()
            consumers.append(consumer)

        async with asyncio.timeout(45):
            ready = await asyncio.gather(*(asyncio.to_thread(samples.get, True, 15) for _ in consumers))
            assert {sample.worker for sample in ready if sample.kind == "ready"} == {
                consumer.pid for consumer in consumers
            }
            async with await aio_pika.connect(rabbit) as connection:
                channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
                exchange = await channel.get_exchange(PAYMENTS_EXCHANGE.name)
                for delivery in deliveries:
                    sends.setdefault(str(delivery.payment_id), monotonic_ns())
                    confirmation = await exchange.publish(
                        aio_pika.Message(
                            delivery.model_dump_json().encode(),
                            content_type="application/json",
                            message_id=str(delivery.event_id),
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                        ),
                        PAYMENTS_NEW_RK,
                        mandatory=True,
                        timeout=3,
                    )
                    assert isinstance(confirmation, Basic.Ack)
                    confirms.setdefault(str(delivery.payment_id), monotonic_ns())
                acked: Counter[str] = Counter()
                while acked != expected_dispositions:
                    sample = await asyncio.to_thread(samples.get, True, 20)
                    observations.append(sample)
                    if sample.kind == "ack":
                        acked[sample.payment] += 1
                        assert acked <= expected_dispositions

            async with session_factory() as session:
                payments = (await session.scalars(select(Payment))).all()
                assert len(payments) == 11
                assert {payment.id for payment in payments} == {delivery.payment_id for delivery in events}
                assert all(payment.status is PaymentStatus.SUCCEEDED for payment in payments)
                assert all(
                    payment.webhook_status is WebhookStatus.DELIVERED and payment.webhook_attempts == 1
                    for payment in payments
                )
                assert all(payment.attempts == 1 for payment in payments)
    finally:
        stop.set()
        for consumer in consumers:
            await asyncio.to_thread(consumer.join, 5)
            if consumer.is_alive():
                consumer.terminate()
                await asyncio.to_thread(consumer.join, 5)
        samples.close()
        samples.join_thread()
    assert [consumer.exitcode for consumer in consumers] == [0, 0]

    started = {sample.payment: sample.timestamp for sample in observations if sample.kind == "gateway-enter"}
    admitted: dict[str, int] = {}
    peak_connections: defaultdict[int, int] = defaultdict(int)
    peak_handlers: defaultdict[int, int] = defaultdict(int)
    for sample in observations:
        if sample.kind == "admit":
            admitted.setdefault(sample.payment, sample.timestamp)
            peak_handlers[sample.worker] = max(peak_handlers[sample.worker], sample.value)
        if sample.kind == "checkout":
            peak_connections[sample.worker] = max(peak_connections[sample.worker], sample.value)

    payment_ids = {str(payment.payment_id) for payment in events}
    assert Counter(sample.payment for sample in observations if sample.kind == "gateway-enter") == dict.fromkeys(
        payment_ids, 1
    )
    assert Counter(sample.payment for sample in observations if sample.kind == "gateway-exit") == dict.fromkeys(
        payment_ids, 1
    )
    assert Counter(sample.payment for sample in observations if sample.kind == "webhook") == dict.fromkeys(
        payment_ids, 1
    )
    assert Counter(sample.payment for sample in observations if sample.kind == "admit") == Counter(
        str(delivery.payment_id) for delivery in deliveries
    )
    assert max(sample.value for sample in observations if sample.kind == "webhook") <= 1_000_000_000
    workers = {consumer.pid for consumer in consumers}
    assert set(peak_handlers) == set(peak_connections) == workers
    assert all(1 <= peak <= 5 for peak in peak_handlers.values())
    assert all(10 - peak >= 5 for peak in peak_connections.values())
    assert Counter(sample.worker for sample in observations if sample.kind == "checkout") == Counter(
        sample.worker for sample in observations if sample.kind == "checkin"
    )
    locked_reads = [sample.value for sample in observations if sample.kind == "locked-read"]
    assert len(locked_reads) == len(deliveries)

    independent_ids = [str(delivery.payment_id) for delivery in independent]
    enqueue_wait = max(started[payment_id] - confirms[payment_id] for payment_id in independent_ids)
    send_wait = max(started[payment_id] - sends[payment_id] for payment_id in independent_ids)
    admission_wait = max(started[payment_id] - admitted[payment_id] for payment_id in independent_ids)
    print(
        f"{ordering}: confirmed enqueue to gateway max={enqueue_wait / 1e9:.3f}s, "
        f"publish start to gateway max={send_wait / 1e9:.3f}s, "
        f"admission to gateway max={admission_wait / 1e9:.3f}s, "
        f"locked read max={max(locked_reads) / 1e9:.3f}s, "
        f"peak checkouts={dict(peak_connections)}, peak handlers={dict(peak_handlers)}"
    )
    assert enqueue_wait <= 15_000_000_000

    async with await aio_pika.connect(rabbit) as connection:
        channel = await connection.channel()
        for queue in (PAYMENTS_NEW_QUEUE, RETRY_QUEUE, DLQ):
            declared = await channel.declare_queue(queue.name, passive=True)
            assert declared.declaration_result.message_count == 0
