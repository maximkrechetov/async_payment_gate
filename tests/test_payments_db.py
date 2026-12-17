import asyncio
import hashlib
import hmac
import logging
import socket
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import ArgumentError, DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import GatewaySettings, WebhookSettings, WebhookWorkerSettings, settings
from app.core.exceptions import GatewayUnavailable
from app.db.models import Outbox, OutboxStatus, Payment, PaymentStatus, WebhookDelivery, WebhookStatus
from app.schemas.events import PaymentCreatedEvent
from app.schemas.payments import PaymentCreate
from app.services.gateway import ChargeResult, PaymentGatewayEmulator
from app.services.payments import PaymentService
from app.services.processing import InvalidPaymentAttempt, PaymentProcessor
from app.services.webhook import WebhookNotifier
from app.services.webhook_destination import Resolver
from app.services.webhook_transport import SecureSender
from app.webhook_worker import WebhookWorker, configure_worker_logging

pytestmark = pytest.mark.integration

HEADERS = {"X-API-Key": settings.api_key}


def body(**kw) -> dict[str, Any]:
    return {
        "amount": "100.00",
        "currency": "RUB",
        "description": "test",
        "metadata": {},
        "webhook_url": "http://receiver.test/hook",
        **kw,
    }


def gateway() -> PaymentGatewayEmulator:
    return PaymentGatewayEmulator(GatewaySettings(min_delay=0.0, max_delay=0.0))


@asynccontextmanager
async def notifier(handler):
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    try:
        yield WebhookNotifier(client.post, WebhookSettings(base_delay=0.0, max_attempts=3, timeout=1.0))
    finally:
        await client.aclose()


def ok(request: httpx.Request) -> httpx.Response:
    return httpx.Response(200)


async def make_payment(session, **kw) -> Payment:
    result = await PaymentService(session).create(PaymentCreate(**body(**kw)), str(uuid4()))
    return result.payment


async def test_create_202_and_outbox_row(api, session) -> None:
    resp = await api.post("/api/v1/payments", json=body(), headers={**HEADERS, "Idempotency-Key": "k1"})
    assert resp.status_code == 202
    payment_id = resp.json()["payment_id"]

    event = await session.scalar(select(Outbox).where(Outbox.payment_id == payment_id))
    assert event is not None
    assert event.status is OutboxStatus.PENDING
    assert event.payload["payment_id"] == payment_id


async def test_idempotent_replay(api) -> None:
    headers = {**HEADERS, "Idempotency-Key": "same"}
    first = await api.post("/api/v1/payments", json=body(), headers=headers)
    second = await api.post("/api/v1/payments", json=body(), headers=headers)
    assert first.json()["payment_id"] == second.json()["payment_id"]
    assert second.headers["X-Idempotent-Replay"] == "true"


async def test_get_payment(api) -> None:
    created = await api.post("/api/v1/payments", json=body(), headers={**HEADERS, "Idempotency-Key": "g1"})
    pid = created.json()["payment_id"]
    got = await api.get(f"/api/v1/payments/{pid}", headers=HEADERS)
    assert got.status_code == 200
    assert got.json()["amount"] == "100.00"
    assert got.json()["metadata"] == {}
    assert (await api.get(f"/api/v1/payments/{uuid4()}", headers=HEADERS)).status_code == 404


async def test_integrity_error_without_existing_key_is_reraised(session, monkeypatch) -> None:
    failure = IntegrityError("insert outbox", {}, ValueError("unrelated constraint"))

    def fail_insert(self, event):
        raise failure

    monkeypatch.setattr("app.repositories.outbox.OutboxRepository.add", fail_insert)
    with pytest.raises(IntegrityError) as caught:
        await PaymentService(session).create(PaymentCreate(**body()), "unrelated")
    assert caught.value is failure
    assert await session.scalar(select(func.count()).select_from(Payment)) == 0
    assert await session.scalar(select(func.count()).select_from(Outbox)) == 0


async def test_outbox_rollback_leaves_no_payment(session, monkeypatch) -> None:
    def boom(self, event):
        raise RuntimeError("outbox insert failed")

    monkeypatch.setattr("app.repositories.outbox.OutboxRepository.add", boom)
    with pytest.raises(RuntimeError):
        await PaymentService(session).create(PaymentCreate(**body()), "atomic")
    await session.rollback()

    assert await session.scalar(select(func.count()).select_from(Payment)) == 0
    assert await session.scalar(select(func.count()).select_from(Outbox)) == 0


async def test_process_success(session, session_factory) -> None:
    payment = await make_payment(session, metadata={"force": "succeed"})
    async with notifier(ok) as n:
        await PaymentProcessor(session, gateway()).handle(PaymentCreatedEvent(payment_id=payment.id))
        assert await WebhookWorker(session_factory, n, WebhookWorkerSettings()).run_once()
    await session.refresh(payment)
    assert payment.status is PaymentStatus.SUCCEEDED
    assert payment.webhook_status is WebhookStatus.DELIVERED
    assert payment.webhook_attempts == 1
    assert payment.processed_at is not None


async def test_process_decline_is_not_retried(session, session_factory) -> None:
    payment = await make_payment(session, metadata={"force": "decline"})
    async with notifier(ok) as n:
        await PaymentProcessor(session, gateway()).handle(PaymentCreatedEvent(payment_id=payment.id))
        assert await WebhookWorker(session_factory, n, WebhookWorkerSettings()).run_once()
    await session.refresh(payment)
    assert payment.status is PaymentStatus.FAILED
    assert payment.webhook_status is WebhookStatus.DELIVERED


async def test_process_technical_error_keeps_pending(session) -> None:
    payment = await make_payment(session, metadata={"force": "crash"})
    with pytest.raises(GatewayUnavailable):
        await PaymentProcessor(session, gateway()).handle(PaymentCreatedEvent(payment_id=payment.id))
    await session.refresh(payment)
    assert payment.status is PaymentStatus.PENDING


async def test_consumer_is_idempotent(session, session_factory) -> None:
    payment = await make_payment(session, metadata={"force": "succeed"})
    calls = []

    async def counting_handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url)
        return httpx.Response(200)

    async with notifier(counting_handler) as n:
        processor = PaymentProcessor(session, gateway())
        event = PaymentCreatedEvent(payment_id=payment.id)
        await processor.handle(event)
        await processor.handle(event)
        worker = WebhookWorker(session_factory, n, WebhookWorkerSettings())
        assert await worker.run_once()
        assert not await worker.run_once()
    assert len(calls) == 1
    await session.refresh(payment)
    assert payment.attempts == 1


@pytest.mark.parametrize("succeeded", [True, False])
async def test_concurrent_deliveries_charge_once(session_factory, succeeded: bool) -> None:
    async with session_factory() as setup:
        payment_id = (await make_payment(setup)).id
        independent_id = (await make_payment(setup)).id

    calls = 0
    webhook_calls: list[str] = []
    first_entered, duplicate_entered, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    class ControlledGateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            nonlocal calls
            if payment.id == payment_id:
                calls += 1
                (first_entered if calls == 1 else duplicate_entered).set()
                await release.wait()
            return ChargeResult(succeeded, "controlled outcome")

    def record_webhook(request: httpx.Request) -> httpx.Response:
        webhook_calls.append(request.headers["X-Payment-Id"])
        return httpx.Response(200)

    async with (
        session_factory() as first,
        session_factory() as second,
        session_factory() as observer,
        session_factory() as independent,
        asyncio.timeout(10),
        asyncio.TaskGroup() as tasks,
    ):
        gateway_double = ControlledGateway(settings.gateway)
        event = PaymentCreatedEvent(payment_id=payment_id)
        second_pid = await second.scalar(text("select pg_backend_pid()"))
        tasks.create_task(PaymentProcessor(first, gateway_double).handle(event))
        try:
            await first_entered.wait()
            tasks.create_task(PaymentProcessor(second, gateway_double).handle(event))
            await PaymentProcessor(independent, gateway_double).handle(PaymentCreatedEvent(payment_id=independent_id))
            while not duplicate_entered.is_set():
                if await observer.scalar(text("select cardinality(pg_blocking_pids(:pid)) > 0"), {"pid": second_pid}):
                    break
                await asyncio.sleep(0.01)
        finally:
            release.set()

    assert not duplicate_entered.is_set(), "second delivery entered gateway before the first finished"
    assert calls == 1
    async with notifier(record_webhook) as n:
        worker = WebhookWorker(session_factory, n, WebhookWorkerSettings())
        assert await worker.run_once()
        assert await worker.run_once()
        assert not await worker.run_once()
    assert webhook_calls.count(str(payment_id)) == 1
    assert webhook_calls.count(str(independent_id)) == 1
    async with session_factory() as fresh:
        persisted = await fresh.get(Payment, payment_id)
        assert persisted is not None
        assert persisted.status is (PaymentStatus.SUCCEEDED if succeeded else PaymentStatus.FAILED)
        assert persisted.attempts == 1
        assert persisted.webhook_status is WebhookStatus.DELIVERED


async def test_attempt_guard_preserves_legacy_rows_and_terminal_outcome(session_factory) -> None:
    async with session_factory() as session:
        payment = await make_payment(session, metadata={"force": "crash"})
        payment.attempts = 2
        await session.commit()
        payment_id = payment.id

    async with session_factory() as stale, session_factory() as current:
        cached = await stale.get(Payment, payment_id)
        assert cached is not None
        stale_processor = PaymentProcessor(stale, gateway())
        processor = PaymentProcessor(current, gateway())
        assert not await stale_processor.handle(PaymentCreatedEvent(payment_id=payment_id, attempt=1))
        with pytest.raises(InvalidPaymentAttempt):
            await processor.handle(PaymentCreatedEvent(payment_id=payment_id, attempt=4))
        with pytest.raises(GatewayUnavailable):
            await processor.handle(PaymentCreatedEvent(payment_id=payment_id, attempt=2))
        # Repopulate a stale identity map and finalize from a different session.
        await stale.refresh(cached)
        assert await processor.handle(PaymentCreatedEvent(payment_id=payment_id, attempt=3))
        assert not await stale_processor.handle(PaymentCreatedEvent(payment_id=payment_id, attempt=3))

    async with session_factory() as fresh:
        persisted = await fresh.get(Payment, payment_id)
        assert persisted is not None
        assert persisted.attempts == 3
        assert persisted.status is PaymentStatus.FAILED
        assert persisted.webhook_status is WebhookStatus.PENDING


async def test_initial_attempt_rejects_gaps(session, monkeypatch) -> None:
    monkeypatch.setattr(settings.retry, "max_attempts", 4)
    payment = await make_payment(session, metadata={"force": "succeed"})
    payment_id = payment.id
    processor = PaymentProcessor(session, gateway())
    for attempt in (0, 2, 5):
        with pytest.raises(InvalidPaymentAttempt):
            await processor.handle(PaymentCreatedEvent(payment_id=payment_id, attempt=attempt))
    await session.refresh(payment)
    assert payment.attempts == 0
    assert payment.status is PaymentStatus.PENDING


async def test_final_gateway_failure_cannot_overwrite_concurrent_success(session_factory) -> None:
    async with session_factory() as setup:
        payment = await make_payment(setup)
        payment.attempts = 2
        await setup.commit()
        payment_id = payment.id
    entered, finish = asyncio.Event(), asyncio.Event()
    failed_calls = 0

    class SuccessfulGateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            entered.set()
            await finish.wait()
            return ChargeResult(True, "controlled outcome")

    class FailingGateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            nonlocal failed_calls
            failed_calls += 1
            raise GatewayUnavailable("controlled outage")

    async with (
        session_factory() as owner,
        session_factory() as contender,
        session_factory() as observer,
        asyncio.timeout(10),
        asyncio.TaskGroup() as tasks,
    ):
        contender_pid = await contender.scalar(text("select pg_backend_pid()"))
        tasks.create_task(
            PaymentProcessor(owner, SuccessfulGateway(settings.gateway)).handle(
                PaymentCreatedEvent(payment_id=payment_id, attempt=2)
            )
        )
        try:
            await entered.wait()
            final = tasks.create_task(
                PaymentProcessor(contender, FailingGateway(settings.gateway)).handle(
                    PaymentCreatedEvent(payment_id=payment_id, attempt=3)
                )
            )
            while not await observer.scalar(
                text("select cardinality(pg_blocking_pids(:pid)) > 0"), {"pid": contender_pid}
            ):
                if final.done():
                    break
                await asyncio.sleep(0.01)
        finally:
            finish.set()

    assert not final.result()
    assert failed_calls == 0
    async with session_factory() as fresh:
        persisted = await fresh.get(Payment, payment_id)
        assert persisted is not None
        assert persisted.status is PaymentStatus.SUCCEEDED
        assert persisted.attempts == 2


@pytest.mark.parametrize("failure", ["cancel", "gateway_timeout", "lock_timeout", "connection_loss"])
async def test_interrupted_processing_releases_lock(session_factory, monkeypatch, failure: str) -> None:
    async with session_factory() as setup:
        payment_id = (await make_payment(setup, metadata={"force": "succeed"})).id
    event = PaymentCreatedEvent(payment_id=payment_id)
    entered, release = asyncio.Event(), asyncio.Event()

    class WaitingGateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            entered.set()
            await release.wait()
            return ChargeResult(True, "controlled outcome")

    async with (
        session_factory() as owner,
        session_factory() as other,
        asyncio.timeout(10),
    ):
        if failure == "gateway_timeout":
            monkeypatch.setattr("app.services.processing.GATEWAY_TIMEOUT", 0.1)
        owner_pid = await owner.scalar(text("select pg_backend_pid()"))
        task = asyncio.create_task(PaymentProcessor(owner, WaitingGateway(settings.gateway)).handle(event))
        try:
            await entered.wait()
            if failure == "connection_loss":
                assert await other.scalar(text("select pg_terminate_backend(:pid)"), {"pid": owner_pid})
                await other.rollback()
                release.set()
                with pytest.raises(DBAPIError):
                    await task
            elif failure == "gateway_timeout":
                with pytest.raises(TimeoutError):
                    await task
            else:
                if failure == "lock_timeout":
                    monkeypatch.setattr("app.services.processing.LOCK_TIMEOUT", "100ms")
                    with pytest.raises(DBAPIError) as raised:
                        await PaymentProcessor(other, gateway()).handle(event)
                    assert getattr(raised.value.orig, "sqlstate", None) == "55P03"
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        pending = await other.get(Payment, payment_id)
        assert pending is not None
        assert pending.status is PaymentStatus.PENDING
        assert pending.attempts == 0
        await PaymentProcessor(other, gateway()).handle(event)
        async with session_factory() as fresh:
            persisted = await fresh.get(Payment, payment_id)
            assert persisted is not None
            assert persisted.status is PaymentStatus.SUCCEEDED


@pytest.mark.parametrize("error", [TimeoutError, RuntimeError, ArgumentError])
@pytest.mark.parametrize("server_committed", [True, False])
async def test_unknown_commit_outcome_is_resolved_on_redelivery(
    session_factory, monkeypatch, server_committed: bool, error
) -> None:
    async with session_factory() as setup:
        payment_id = (await make_payment(setup, metadata={"force": "succeed"})).id
    calls = 0

    class CountingGateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            nonlocal calls
            calls += 1
            return await super().charge(payment)

    async with asyncio.timeout(30), session_factory() as owner, session_factory() as fresh:
        actual_commit = owner.commit
        locked_reads = 0
        actual_get = owner.get

        async def observe_get(*args, **kwargs):
            nonlocal locked_reads
            row = await actual_get(*args, **kwargs)
            if kwargs.get("with_for_update") and kwargs.get("populate_existing"):
                locked_reads += 1
            return row

        monkeypatch.setattr(owner, "get", observe_get)

        async def lose_commit_reply() -> None:
            if server_committed:
                await actual_commit()
            else:
                await owner.flush()
            raise error("simulated missing commit response")

        monkeypatch.setattr(owner, "commit", lose_commit_reply)
        controlled = CountingGateway(GatewaySettings(min_delay=0, max_delay=0))
        event = PaymentCreatedEvent(payment_id=payment_id)
        if server_committed:
            assert not await PaymentProcessor(owner, controlled).handle(event)
        else:
            with pytest.raises(error):
                await PaymentProcessor(owner, controlled).handle(event)
            rolled_back = await fresh.get(Payment, payment_id)
            assert rolled_back is not None and rolled_back.status is PaymentStatus.PENDING
            assert await fresh.get(WebhookDelivery, payment_id) is None
        assert locked_reads == 2
        assert not owner.in_transaction()
        await PaymentProcessor(fresh, controlled).handle(event)
        persisted = await fresh.get(Payment, payment_id)
        assert persisted is not None
        assert persisted.status is PaymentStatus.SUCCEEDED
        assert persisted.webhook_status is WebhookStatus.PENDING
        assert await fresh.get(WebhookDelivery, payment_id) is not None
        assert calls == (1 if server_committed else 2)


@pytest.mark.parametrize("failed_read", [False, True])
@pytest.mark.parametrize("pending", [False, True])
async def test_commit_signal_cannot_authorize_gateway_retry(
    session_factory, monkeypatch, failed_read: bool, pending: bool
) -> None:
    from app.broker.handlers import _failure_reason

    async with session_factory() as setup:
        payment_id = (await make_payment(setup)).id
    calls = []

    class Gateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            calls.append(payment.attempts)
            if pending:
                raise GatewayUnavailable("controlled outage")
            return ChargeResult(True, "controlled")

    async with asyncio.timeout(30), session_factory() as owner, session_factory() as observer:
        commit = owner.commit

        async def uncertain_commit() -> None:
            await commit()
            if failed_read:

                async def fail_get(*args, **kwargs):
                    raise ArgumentError("read failure")

                monkeypatch.setattr(owner, "get", fail_get)
            raise GatewayUnavailable("misleading commit signal")

        monkeypatch.setattr(owner, "commit", uncertain_commit)
        gateway = Gateway(GatewaySettings())
        processor = PaymentProcessor(owner, gateway)
        event = PaymentCreatedEvent(payment_id=payment_id)
        if pending or failed_read:
            with pytest.raises(ArgumentError if failed_read else GatewayUnavailable) as failure:
                await processor.handle(event)
            assert _failure_reason(failure.value, processor.failure_origin) == (
                "reconciliation_unknown" if failed_read else "commit_unknown"
            )
        else:
            assert not await processor.handle(event)
        assert not owner.in_transaction()
        stored = await observer.get(Payment, payment_id, with_for_update=True)
        assert stored.attempts == 1
        assert stored.status is (PaymentStatus.PENDING if pending else PaymentStatus.SUCCEEDED)
        assert (await observer.get(WebhookDelivery, payment_id) is None) is pending
        if not pending:
            assert not await PaymentProcessor(observer, gateway).handle(event)
        assert calls == [1]


async def test_stranded_webhook_recovers_after_terminal_commit(session_factory, monkeypatch) -> None:
    async with session_factory() as setup:
        payment_id = (await make_payment(setup, metadata={"force": "succeed"})).id
    event = PaymentCreatedEvent(payment_id=payment_id)
    committed = asyncio.Event()
    gateway_calls = 0
    webhook_calls = 0

    class CountingGateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            nonlocal gateway_calls
            gateway_calls += 1
            return await super().charge(payment)

    def receiver(request: httpx.Request) -> httpx.Response:
        nonlocal webhook_calls
        webhook_calls += 1
        return httpx.Response(200)

    controlled = CountingGateway(GatewaySettings(min_delay=0, max_delay=0))
    async with asyncio.timeout(10), notifier(receiver) as n, session_factory() as consumer:
        actual_commit = consumer.commit

        async def stop_after_commit() -> None:
            await actual_commit()
            committed.set()
            await asyncio.Future()

        monkeypatch.setattr(consumer, "commit", stop_after_commit)
        task = asyncio.create_task(PaymentProcessor(consumer, controlled).handle(event))
        try:
            await committed.wait()
            async with session_factory() as observer:
                terminal = await observer.get(Payment, payment_id)
                assert terminal is not None
                assert terminal.status is PaymentStatus.SUCCEEDED
            assert webhook_calls == 0
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        assert await WebhookWorker(session_factory, n, WebhookWorkerSettings()).run_once()
        async with session_factory() as fresh:
            persisted = await fresh.get(Payment, payment_id)
            assert persisted is not None
            assert gateway_calls == 1
            assert persisted.webhook_status is WebhookStatus.DELIVERED, "stranded webhook was not recovered"
            assert webhook_calls == 1


@pytest.mark.parametrize("failure", ["cancel", "lost_response", "drain"])
async def test_webhook_inflight_recovery(session_factory, failure: str) -> None:
    async with session_factory() as setup:
        payment_id = (await make_payment(setup, metadata={"force": "succeed"})).id
        await PaymentProcessor(setup, gateway()).handle(PaymentCreatedEvent(payment_id=payment_id))
    entered, release, stop = asyncio.Event(), asyncio.Event(), asyncio.Event()
    posts = 0

    async def sink(request: httpx.Request) -> httpx.Response:
        nonlocal posts
        posts += 1
        if posts == 1:
            entered.set()
            if failure == "lost_response":
                raise httpx.ReadTimeout("injected loss after receiver acceptance", request=request)
            await release.wait()
        return httpx.Response(200)

    async with asyncio.timeout(10), notifier(sink) as n:
        worker = WebhookWorker(session_factory, n, WebhookWorkerSettings(concurrency=1))
        if failure == "lost_response":
            assert await worker.run_once()
        else:
            task = asyncio.create_task(worker.run(stop))
            try:
                await entered.wait()
                async with session_factory() as observer:
                    job = await observer.get(WebhookDelivery, payment_id)
                    assert job is not None and job.owner_token is not None
                    assert job.reserved_attempts == 1
                if failure == "cancel":
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
                else:
                    stop.set()
                    release.set()
                    await task
            finally:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
        if failure != "drain":
            async with session_factory.begin() as observer:
                payment = await observer.get(Payment, payment_id)
                assert payment is not None and payment.webhook_status is WebhookStatus.PENDING
                await observer.execute(
                    update(WebhookDelivery)
                    .where(WebhookDelivery.payment_id == payment_id)
                    .values(available_at=func.clock_timestamp() - text("interval '60 seconds'"))
                )
            restarted = WebhookWorker(session_factory, n, WebhookWorkerSettings())
            await restarted.run_once()
            if posts == 1:
                await restarted.run_once()
            assert not await restarted.run_once()
        async with session_factory() as fresh:
            payment = await fresh.get(Payment, payment_id)
            assert payment is not None and payment.webhook_status is WebhookStatus.DELIVERED
            assert payment.webhook_attempts == posts == (1 if failure == "drain" else 2)


@pytest.mark.parametrize(
    ("phase", "committed"), [("claim", False), ("claim", True), ("outcome", False), ("outcome", True)]
)
async def test_webhook_worker_commit_uncertainty(engine, session_factory, phase: str, committed: bool) -> None:
    async with session_factory() as setup:
        payment_id = (await make_payment(setup, metadata={"force": "succeed"})).id
        await PaymentProcessor(setup, gateway()).handle(PaymentCreatedEvent(payment_id=payment_id))
    commits = 0
    posts = 0

    class FaultSession(AsyncSession):
        async def commit(self) -> None:
            nonlocal commits
            commits += 1
            injected = commits == 1 if phase == "claim" else commits >= 3
            if not injected or committed:
                await super().commit()
            if injected:
                raise TimeoutError("injected commit uncertainty")

    def sink(request: httpx.Request) -> httpx.Response:
        nonlocal posts
        posts += 1
        return httpx.Response(200)

    async with asyncio.timeout(10), notifier(sink) as n:
        fault_sessions = async_sessionmaker[AsyncSession](
            engine, class_=FaultSession, expire_on_commit=False, autoflush=False
        )
        await WebhookWorker(fault_sessions, n, WebhookWorkerSettings()).run_once()
        async with session_factory.begin() as inspect:
            payment = await inspect.get(Payment, payment_id)
            assert payment is not None
            assert payment.status is PaymentStatus.SUCCEEDED
            if committed:
                assert payment.webhook_status is WebhookStatus.DELIVERED
                assert posts == 1
            else:
                assert payment.webhook_status is WebhookStatus.PENDING
                assert posts == (0 if phase == "claim" else 1)
                await inspect.execute(
                    update(WebhookDelivery)
                    .where(WebhookDelivery.payment_id == payment_id)
                    .values(available_at=func.clock_timestamp() - text("interval '60 seconds'"))
                )
        restarted = WebhookWorker(session_factory, n, WebhookWorkerSettings())
        await restarted.run_once()
        if not committed:
            await restarted.run_once()
        assert not await restarted.run_once()
        assert posts == (2 if phase == "outcome" and not committed else 1)
        async with session_factory() as fresh:
            outcome = await fresh.get(Payment, payment_id)
            assert outcome is not None
            assert outcome.webhook_status is WebhookStatus.DELIVERED
            assert outcome.webhook_attempts == (2 if phase == "outcome" and not committed else 1)


async def test_webhook_retries_then_delivers(session, session_factory) -> None:
    payment = await make_payment(session, metadata={"force": "succeed"})
    attempts = []

    def flaky(request: httpx.Request) -> httpx.Response:
        attempts.append(1)
        if len(attempts) == 2:
            raise httpx.ReadTimeout("injected timeout", request=request)
        return httpx.Response(500 if len(attempts) == 1 else 200)

    async with notifier(flaky) as n:
        await PaymentProcessor(session, gateway()).handle(PaymentCreatedEvent(payment_id=payment.id))
        worker = WebhookWorker(session_factory, n, WebhookWorkerSettings())
        for delay in (1, 2):
            async with session_factory() as before:
                earliest = await before.scalar(select(func.clock_timestamp()))
                assert earliest is not None
            assert await worker.run_once()
            async with session_factory.begin() as inspect:
                latest = await inspect.scalar(select(func.clock_timestamp()))
                job = await inspect.get(WebhookDelivery, payment.id)
                assert latest is not None and job is not None and job.available_at is not None
                assert earliest + timedelta(seconds=delay) <= job.available_at <= latest + timedelta(seconds=delay)
                job.available_at = latest - timedelta(seconds=1)
            # Each iteration opens a new worker lifetime with the persisted budget.
            worker = WebhookWorker(session_factory, n, WebhookWorkerSettings())
        assert await worker.run_once()
        assert not await worker.run_once()
    await session.refresh(payment)
    assert len(attempts) == 3
    assert payment.webhook_status is WebhookStatus.DELIVERED
    assert payment.webhook_attempts == 3


async def test_webhook_failure_does_not_rollback_payment(session, session_factory, monkeypatch) -> None:
    monkeypatch.setattr(settings.webhook, "base_delay", 0.0)
    payment = await make_payment(session, metadata={"force": "succeed"})
    async with notifier(lambda r: httpx.Response(500)) as n:
        await PaymentProcessor(session, gateway()).handle(PaymentCreatedEvent(payment_id=payment.id))
        worker = WebhookWorker(session_factory, n, WebhookWorkerSettings())
        for _ in range(3):
            assert await worker.run_once()
        assert not await worker.run_once()
    await session.refresh(payment)
    assert payment.status is PaymentStatus.SUCCEEDED
    assert payment.webhook_status is WebhookStatus.FAILED
    assert payment.webhook_error


async def test_webhook_signature(session, session_factory) -> None:

    payment = await make_payment(session, metadata={"force": "succeed"})
    signature = ""
    raw_body = b""

    def capture(request: httpx.Request) -> httpx.Response:
        nonlocal signature, raw_body
        signature = request.headers["X-Signature"]
        raw_body = request.content
        return httpx.Response(200)

    async with notifier(capture) as n:
        await PaymentProcessor(session, gateway()).handle(PaymentCreatedEvent(payment_id=payment.id))
        assert await WebhookWorker(session_factory, n, WebhookWorkerSettings()).run_once()

    expected = hmac.new(settings.webhook.secret.encode(), raw_body, hashlib.sha256).hexdigest()
    assert signature == f"sha256={expected}"


async def test_worker_log_omits_webhook_url(session_factory, caplog, monkeypatch) -> None:
    async with session_factory() as setup:
        payment = await make_payment(setup, webhook_url="http://receiver.test/private?key=synthetic-secret-marker")
        await PaymentProcessor(setup, gateway()).handle(PaymentCreatedEvent(payment_id=payment.id))
    client_logger = logging.getLogger("httpx")
    previous_level = client_logger.level
    # Alembic's fixture logging configuration can disable already imported loggers.
    monkeypatch.setattr(client_logger, "disabled", False)
    monkeypatch.setattr(logging.getLogger("app.webhook_worker"), "disabled", False)
    with caplog.at_level(logging.INFO):
        try:
            configure_worker_logging()
            async with notifier(lambda request: httpx.Response(400)) as n:
                assert await WebhookWorker(session_factory, n, WebhookWorkerSettings()).run_once()
        finally:
            client_logger.setLevel(previous_level)
    assert "synthetic-secret-marker" not in caplog.text
    assert "attempt=1 outcome=unsuccessful" in caplog.text


@pytest.mark.parametrize(
    ("phase", "outcome", "code"),
    [
        ("dns", "unsuccessful", "dns_timeout"),
        ("http", "unknown", "http_attempt_deadline"),
        ("temporary", "unsuccessful", "dns_unavailable"),
        ("permanent", "resolution_failed", "dns_no_address"),
        ("denied", "policy_rejected", "destination_blocked"),
    ],
)
async def test_worker_destination_outcomes(engine, session_factory, monkeypatch, phase, outcome, code) -> None:
    async with session_factory() as setup:
        payment = await make_payment(setup, metadata={"force": "succeed"})
        await PaymentProcessor(setup, gateway()).handle(PaymentCreatedEvent(payment_id=payment.id))

    entered = asyncio.Event()
    calls = []

    async def lookup(self, host, port):
        assert engine.pool.checkedout() == 0
        entered.set()
        if phase == "dns":
            await asyncio.Event().wait()
        if phase == "temporary":
            raise socket.gaierror(socket.EAI_AGAIN, "sensitive-marker")
        if phase == "permanent":
            raise socket.gaierror(socket.EAI_NODATA, "sensitive-marker")
        ip = "127.0.0.1" if phase == "denied" else "8.8.8.8"
        return [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", (ip, port))]

    async def intercepted_post(self, *args, **kwargs):
        assert engine.pool.checkedout() == 0
        calls.append(1)
        await asyncio.Event().wait()

    monkeypatch.setattr(Resolver, "lookup", lookup)
    monkeypatch.setattr(socket, "EAI_NODATA", -12345, raising=False)
    monkeypatch.setattr(httpx.AsyncClient, "post", intercepted_post)
    config = WebhookWorkerSettings(attempt_deadline=0.25)
    sender = SecureSender(config, timeout=0.25)
    worker = WebhookWorker(session_factory, WebhookNotifier(sender, WebhookSettings(timeout=0.25)), config)
    try:
        async with asyncio.timeout(5):
            assert await worker.run_once()
            assert entered.is_set() and len(calls) == int(phase == "http")
            terminal = phase in {"permanent", "denied"}
            if terminal:
                assert not await worker.run_once()
    finally:
        sender.close()
    async with session_factory() as verify:
        job = await verify.get(WebhookDelivery, payment.id)
        stored = await verify.get(Payment, payment.id)
        assert job.last_outcome == outcome and stored.webhook_error == code
        assert stored.webhook_status == (WebhookStatus.FAILED if terminal else WebhookStatus.PENDING)
        assert stored.status == PaymentStatus.SUCCEEDED
        assert stored.webhook_attempts == job.reserved_attempts == 1
        assert job.max_attempts > 1 and job.owner_token is None


async def test_enum_schema_parity(session) -> None:
    from sqlalchemy.dialects.postgresql import ENUM as PgEnum

    from app.db.base import Base

    for table in Base.metadata.tables.values():
        for column in table.columns:
            if isinstance(column.type, PgEnum):
                udt = await session.scalar(
                    text("SELECT udt_name FROM information_schema.columns WHERE table_name = :t AND column_name = :c"),
                    {"t": table.name, "c": column.name},
                )
                assert udt == column.type.name, f"{table.name}.{column.name}: {udt}"
