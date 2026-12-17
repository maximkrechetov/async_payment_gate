from __future__ import annotations

import asyncio
import logging
import multiprocessing
import os
from collections import Counter, defaultdict
from queue import Empty
from time import monotonic_ns
from typing import TYPE_CHECKING, NamedTuple
from urllib.parse import unquote, urlsplit
from uuid import UUID, uuid4

import aio_pika
import httpx
import pytest
from pamqp.commands import Basic
from sqlalchemy import func, select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.broker.topology import DLQ, PAYMENTS_EXCHANGE, PAYMENTS_NEW_QUEUE, PAYMENTS_NEW_RK, RETRY_QUEUE
from app.db.models import Payment, PaymentStatus, WebhookDelivery, WebhookStatus
from app.schemas.events import PaymentCreatedEvent
from app.schemas.payments import PaymentCreate
from app.services.payments import PaymentService

if TYPE_CHECKING:
    from multiprocessing.process import BaseProcess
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

    original_ack = RabbitMessage.ack

    async def ack(message: RabbitMessage, multiple: bool = False) -> None:
        await original_ack(message, multiple)
        record("ack", str(message.raw_message.message_id))

    async def serve() -> None:
        gateway = ObservedGateway(settings.gateway)
        with pytest.MonkeyPatch.context() as instrumentation:
            instrumentation.setattr(handlers, "PaymentProcessor", ObservedProcessor)
            instrumentation.setattr(handlers, "get_gateway", lambda: gateway)
            instrumentation.setattr(RabbitMessage, "ack", ack)
            await app.start()
            try:
                record("ready")
                await asyncio.to_thread(stop.wait)
            finally:
                await app.stop()

    asyncio.run(serve())


async def wait_for_delivered(
    factory: async_sessionmaker[AsyncSession], payment_ids: set[UUID], seconds: float
) -> list[Payment]:
    async with asyncio.timeout(seconds):
        while True:
            async with factory() as observer:
                rows = list((await observer.scalars(select(Payment).where(Payment.id.in_(payment_ids)))).all())
            if len(rows) == len(payment_ids) and all(row.webhook_status is WebhookStatus.DELIVERED for row in rows):
                return rows
            await asyncio.sleep(0.01)


def run_observed_webhook_worker(samples: Queue[Sample], release: Event, stop: Event) -> None:
    from sqlalchemy import event
    from sqlalchemy.pool import AsyncAdaptedQueuePool, ConnectionPoolEntry

    from app.core.config import PostgresSettings, WebhookSettings, WebhookWorkerSettings
    from app.repositories.webhook_deliveries import WebhookRequest
    from app.services.webhook import DeliveryResult, WebhookNotifier
    from app.webhook_worker import WebhookWorker, create_worker_engine

    worker = os.getpid()

    def record(kind: str, payment: str = "", value: int = 0) -> None:
        samples.put(Sample(worker, kind, monotonic_ns(), payment, value))

    async def serve() -> None:
        worker_settings = WebhookWorkerSettings()
        postgres_settings = PostgresSettings()
        webhook_settings = WebhookSettings()
        worker_settings.validate_compatibility(postgres_settings, webhook_settings)
        assert worker_settings.concurrency == 5
        engine = create_worker_engine(postgres_settings, worker_settings.concurrency)
        pool = engine.sync_engine.pool
        assert isinstance(pool, AsyncAdaptedQueuePool)
        assert pool.size() == worker_settings.concurrency
        factory = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
        checked_out = 0
        by_task: dict[object, int] = {}

        @event.listens_for(pool, "checkout")
        def checkout(dbapi_connection: object, connection_record: ConnectionPoolEntry, *args: object) -> None:
            nonlocal checked_out
            checked_out += 1
            checkout_task = asyncio.current_task()
            connection_record.info["load_checkout_task"] = checkout_task
            by_task[checkout_task] = by_task.get(checkout_task, 0) + 1
            record("webhook-checkout", value=checked_out)

        @event.listens_for(pool, "checkin")
        def checkin(dbapi_connection: object, connection_record: ConnectionPoolEntry) -> None:
            nonlocal checked_out
            checked_out -= 1
            checkout_task = connection_record.info.pop("load_checkout_task")
            by_task[checkout_task] -= 1
            if by_task[checkout_task] == 0:
                del by_task[checkout_task]
            record("webhook-checkin", value=checked_out)

        class WorkerFailures(logging.Handler):
            def emit(self, log: logging.LogRecord) -> None:
                if log.getMessage().startswith("Webhook worker DB operation failed"):
                    record("webhook-db-failure")

        async def receive(request: httpx.Request) -> httpx.Response:
            assert by_task.get(asyncio.current_task(), 0) == 0, "webhook POST held its DB connection"
            started = monotonic_ns()
            await asyncio.sleep(0.02)
            record("webhook", request.headers["X-Payment-Id"], monotonic_ns() - started)
            return httpx.Response(200)

        class ObservedNotifier(WebhookNotifier):
            async def send(self, request: WebhookRequest) -> DeliveryResult:
                started = monotonic_ns()
                try:
                    return await super().send(request)
                finally:
                    record("notifier", str(request.payload.payment_id), monotonic_ns() - started)

        start_polling = asyncio.Event()
        local_stop = asyncio.Event()
        slots_ready = asyncio.Event()
        waiting_slots: set[asyncio.Task[object] | None] = set()

        async def bridge(source: Event, target: asyncio.Event) -> None:
            await asyncio.to_thread(source.wait)
            target.set()

        class ObservedWorker(WebhookWorker):
            async def run_once(self) -> bool:
                waiting_slots.add(asyncio.current_task())
                if len(waiting_slots) == worker_settings.concurrency:
                    slots_ready.set()
                await start_polling.wait()
                if local_stop.is_set():
                    return False
                return await super().run_once()

        worker_logger = logging.getLogger("app.webhook_worker")
        failure_observer = WorkerFailures()
        worker_logger.addHandler(failure_observer)
        try:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(receive), timeout=webhook_settings.timeout
            ) as client:
                delivery = ObservedWorker(factory, ObservedNotifier(client.post, webhook_settings), worker_settings)
                ready = asyncio.Event()
                async with asyncio.TaskGroup() as tasks:
                    tasks.create_task(bridge(release, start_polling))
                    tasks.create_task(bridge(stop, local_stop))
                    tasks.create_task(delivery.run(local_stop, ready=ready))
                    await ready.wait()
                    await slots_ready.wait()
                    record("webhook-ready")
        finally:
            worker_logger.removeHandler(failure_observer)
            await engine.dispose()

    asyncio.run(serve())


async def stop_processes(
    processes: list[BaseProcess], stop: Event, samples: Queue[Sample], observations: list[Sample]
) -> None:
    stop.set()
    for process in processes:
        deadline = asyncio.get_running_loop().time() + 20
        while process.is_alive() and asyncio.get_running_loop().time() < deadline:
            drain_observations(samples, observations)
            await asyncio.to_thread(process.join, 0.05)
        if process.is_alive():
            process.terminate()
            await asyncio.to_thread(process.join, 5)


async def await_workers_ready(samples: Queue[Sample], processes: list[BaseProcess]) -> list[Sample]:
    ready: set[int] = set()
    observations: list[Sample] = []
    async with asyncio.timeout(20):
        while len(ready) < len(processes):
            sample = await asyncio.to_thread(samples.get, True, 15)
            if sample.kind == "webhook-ready":
                ready.add(sample.worker)
            else:
                observations.append(sample)
    assert ready == {process.pid for process in processes}
    return observations


def drain_observations(samples: Queue[Sample], observations: list[Sample]) -> None:
    try:
        while True:
            observations.append(samples.get_nowait())
    except Empty:
        pass


def finish_observations(samples: Queue[Sample], observations: list[Sample]) -> None:
    drain_observations(samples, observations)
    samples.close()
    samples.join_thread()


def postgres_environment(pg_dsn: str) -> dict[str, object]:
    postgres = make_url(pg_dsn)
    return {
        "POSTGRES_HOST": postgres.host,
        "POSTGRES_PORT": postgres.port,
        "POSTGRES_USER": postgres.username,
        "POSTGRES_PASSWORD": postgres.password,
        "POSTGRES_DB": postgres.database,
        "POSTGRES_POOL_SIZE": 10,
        "POSTGRES_MAX_OVERFLOW": 20,
        "WEBHOOK_WORKER_CONCURRENCY": 5,
    }


def assert_webhook_observations(observations: list[Sample], payment_ids: set[UUID]) -> None:
    callbacks = [sample for sample in observations if sample.kind == "webhook"]
    notifier_calls = [sample for sample in observations if sample.kind == "notifier"]
    assert Counter(sample.payment for sample in callbacks) == dict.fromkeys(map(str, payment_ids), 1)
    assert Counter(sample.payment for sample in notifier_calls) == dict.fromkeys(map(str, payment_ids), 1)
    assert max(sample.value for sample in callbacks) <= 1_000_000_000
    assert max(sample.value for sample in notifier_calls) <= 1_000_000_000
    assert not any(sample.kind == "webhook-db-failure" for sample in observations)
    checkouts = [sample for sample in observations if sample.kind == "webhook-checkout"]
    assert all(sample.value <= 5 for sample in checkouts)
    assert Counter(sample.worker for sample in checkouts) == Counter(
        sample.worker for sample in observations if sample.kind == "webhook-checkin"
    )


@pytest.mark.integration
@pytest.mark.parametrize("ordering", ["duplicate-first", "interleaved"])
async def test_healthy_consumer_load(ordering, pg_dsn, rabbit, session_factory, monkeypatch) -> None:
    amqp = urlsplit(rabbit)
    child_environment = {
        **postgres_environment(pg_dsn),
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
    webhook_samples: Queue[Sample] = context.Queue()
    release_webhook = context.Event()
    webhook_stop = context.Event()
    consumers: list[BaseProcess] = []
    webhook_worker = context.Process(
        target=run_observed_webhook_worker, args=(webhook_samples, release_webhook, webhook_stop)
    )
    webhook_observations: list[Sample] = []
    observations: list[Sample] = []
    confirms: dict[str, int] = {}
    sends: dict[str, int] = {}
    payment_ids = {delivery.payment_id for delivery in events}
    try:
        webhook_worker.start()
        webhook_observations.extend(await await_workers_ready(webhook_samples, [webhook_worker]))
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
                assert {payment.id for payment in payments} == payment_ids
                assert all(payment.status is PaymentStatus.SUCCEEDED for payment in payments)
                assert all(
                    payment.webhook_status is WebhookStatus.PENDING and payment.webhook_attempts == 0
                    for payment in payments
                )
                assert all(payment.attempts == 1 for payment in payments)
            release_webhook.set()
            payments = await wait_for_delivered(session_factory, payment_ids, seconds=15)
            assert all(payment.webhook_attempts == 1 for payment in payments)
    finally:
        webhook_stop.set()
        release_webhook.set()
        await stop_processes(consumers, stop, samples, observations)
        if webhook_worker.pid is not None:
            await stop_processes([webhook_worker], webhook_stop, webhook_samples, webhook_observations)
        finish_observations(webhook_samples, webhook_observations)
        samples.close()
        samples.join_thread()
    assert [consumer.exitcode for consumer in consumers] == [0, 0]
    assert webhook_worker.exitcode == 0
    assert_webhook_observations(webhook_observations, payment_ids)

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

    expected_payment_ids = dict.fromkeys(map(str, payment_ids), 1)
    assert Counter(sample.payment for sample in observations if sample.kind == "gateway-enter") == expected_payment_ids
    assert Counter(sample.payment for sample in observations if sample.kind == "gateway-exit") == expected_payment_ids
    assert Counter(sample.payment for sample in observations if sample.kind == "admit") == Counter(
        str(delivery.payment_id) for delivery in deliveries
    )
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


@pytest.mark.integration
async def test_healthy_webhook_worker_load(pg_dsn, session_factory, monkeypatch) -> None:
    from app.core.config import GatewaySettings
    from app.services.gateway import PaymentGatewayEmulator
    from app.services.processing import PaymentProcessor

    for name, value in postgres_environment(pg_dsn).items():
        assert value is not None
        monkeypatch.setenv(name, str(value))

    payment_data = PaymentCreate(
        amount="100.00",
        currency="EUR",
        metadata={"force": "succeed"},
        webhook_url="http://receiver.test/hook",
    )
    gateway = PaymentGatewayEmulator(GatewaySettings(min_delay=0, max_delay=0))
    payment_ids: set[UUID] = set()
    async with session_factory() as session:
        service = PaymentService(session)
        processor = PaymentProcessor(session, gateway)
        for _ in range(10):
            payment = (await service.create(payment_data, str(uuid4()))).payment
            payment_ids.add(payment.id)
            assert not await processor.handle(PaymentCreatedEvent(payment_id=payment.id))

    context = multiprocessing.get_context("spawn")
    samples: Queue[Sample] = context.Queue()
    release = context.Event()
    stop = context.Event()
    workers: list[BaseProcess] = []
    observations: list[Sample] = []
    try:
        for _ in range(2):
            worker = context.Process(target=run_observed_webhook_worker, args=(samples, release, stop))
            worker.start()
            workers.append(worker)
        observations.extend(await await_workers_ready(samples, workers))
        async with session_factory() as observer:
            intents = (
                await observer.scalars(
                    select(WebhookDelivery).where(WebhookDelivery.available_at <= func.clock_timestamp())
                )
            ).all()
            assert Counter(intent.payment_id for intent in intents) == dict.fromkeys(payment_ids, 1)
            assert all(intent.state == "pending" and intent.reserved_attempts == 0 for intent in intents)

        started = monotonic_ns()
        release.set()
        payments = await wait_for_delivered(session_factory, payment_ids, seconds=5)
        elapsed = (monotonic_ns() - started) / 1e9
        assert elapsed <= 5
        assert all(payment.status is PaymentStatus.SUCCEEDED and payment.webhook_attempts == 1 for payment in payments)
        async with session_factory() as observer:
            intents = (await observer.scalars(select(WebhookDelivery))).all()
            assert Counter(intent.payment_id for intent in intents) == dict.fromkeys(payment_ids, 1)
            assert all(intent.state == "delivered" and intent.reserved_attempts == 1 for intent in intents)
    finally:
        stop.set()
        release.set()
        await stop_processes(workers, stop, samples, observations)
        finish_observations(samples, observations)
    assert [worker.exitcode for worker in workers] == [0, 0]
    assert_webhook_observations(observations, payment_ids)
    callbacks = [sample for sample in observations if sample.kind == "webhook"]
    assert {sample.worker for sample in callbacks} == {worker.pid for worker in workers}
    print(
        f"TD-002: observed persisted delivery for ten jobs in {elapsed:.3f}s, "
        f"maximum HTTP response duration={max(sample.value for sample in callbacks) / 1e9:.3f}s, "
        f"POSTs per process={dict(Counter(sample.worker for sample in callbacks))}"
    )
