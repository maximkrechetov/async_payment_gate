import asyncio
import hashlib
import hmac
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError

from app.core.config import GatewaySettings, WebhookSettings, settings
from app.core.exceptions import GatewayUnavailable
from app.db.models import Outbox, OutboxStatus, Payment, PaymentStatus, WebhookStatus
from app.schemas.events import PaymentCreatedEvent
from app.schemas.payments import PaymentCreate
from app.services.gateway import ChargeResult, PaymentGatewayEmulator
from app.services.payments import PaymentService
from app.services.processing import InvalidPaymentAttempt, PaymentProcessor
from app.services.webhook import WebhookNotifier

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
        yield WebhookNotifier(client, WebhookSettings(base_delay=0.0, max_attempts=3, timeout=1.0))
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


async def test_outbox_rollback_leaves_no_payment(session, monkeypatch) -> None:
    def boom(self, event):
        raise RuntimeError("outbox insert failed")

    monkeypatch.setattr("app.repositories.outbox.OutboxRepository.add", boom)
    with pytest.raises(RuntimeError):
        await PaymentService(session).create(PaymentCreate(**body()), "atomic")
    await session.rollback()

    assert await session.scalar(select(func.count()).select_from(Payment)) == 0
    assert await session.scalar(select(func.count()).select_from(Outbox)) == 0


async def test_process_success(session) -> None:
    payment = await make_payment(session, metadata={"force": "succeed"})
    async with notifier(ok) as n:
        await PaymentProcessor(session, gateway(), n).handle(PaymentCreatedEvent(payment_id=payment.id))
    await session.refresh(payment)
    assert payment.status is PaymentStatus.SUCCEEDED
    assert payment.webhook_status is WebhookStatus.DELIVERED
    assert payment.webhook_attempts == 1
    assert payment.processed_at is not None


async def test_process_decline_is_not_retried(session) -> None:
    payment = await make_payment(session, metadata={"force": "decline"})
    async with notifier(ok) as n:
        await PaymentProcessor(session, gateway(), n).handle(PaymentCreatedEvent(payment_id=payment.id))
    await session.refresh(payment)
    assert payment.status is PaymentStatus.FAILED
    assert payment.webhook_status is WebhookStatus.DELIVERED


async def test_process_technical_error_keeps_pending(session) -> None:
    payment = await make_payment(session, metadata={"force": "crash"})
    async with notifier(ok) as n:
        with pytest.raises(GatewayUnavailable):
            await PaymentProcessor(session, gateway(), n).handle(PaymentCreatedEvent(payment_id=payment.id))
    await session.refresh(payment)
    assert payment.status is PaymentStatus.PENDING


async def test_consumer_is_idempotent(session) -> None:
    payment = await make_payment(session, metadata={"force": "succeed"})
    calls = []

    async def counting_handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url)
        return httpx.Response(200)

    async with notifier(counting_handler) as n:
        processor = PaymentProcessor(session, gateway(), n)
        event = PaymentCreatedEvent(payment_id=payment.id)
        await processor.handle(event)
        await processor.handle(event)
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
        notifier(record_webhook) as n,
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
        tasks.create_task(PaymentProcessor(first, gateway_double, n).handle(event))
        try:
            await first_entered.wait()
            tasks.create_task(PaymentProcessor(second, gateway_double, n).handle(event))
            await PaymentProcessor(independent, gateway_double, n).handle(
                PaymentCreatedEvent(payment_id=independent_id)
            )
            while not duplicate_entered.is_set():
                if await observer.scalar(text("select cardinality(pg_blocking_pids(:pid)) > 0"), {"pid": second_pid}):
                    break
                await asyncio.sleep(0.01)
        finally:
            release.set()

    assert not duplicate_entered.is_set(), "second delivery entered gateway before the first finished"
    assert calls == 1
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

    async with session_factory() as stale, session_factory() as current, notifier(ok) as n:
        cached = await stale.get(Payment, payment_id)
        assert cached is not None
        stale_processor = PaymentProcessor(stale, gateway(), n)
        processor = PaymentProcessor(current, gateway(), n)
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
    async with notifier(ok) as n:
        processor = PaymentProcessor(session, gateway(), n)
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
        notifier(ok) as n,
        asyncio.timeout(10),
        asyncio.TaskGroup() as tasks,
    ):
        contender_pid = await contender.scalar(text("select pg_backend_pid()"))
        tasks.create_task(
            PaymentProcessor(owner, SuccessfulGateway(settings.gateway), n).handle(
                PaymentCreatedEvent(payment_id=payment_id, attempt=2)
            )
        )
        try:
            await entered.wait()
            final = tasks.create_task(
                PaymentProcessor(contender, FailingGateway(settings.gateway), n).handle(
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
        notifier(ok) as n,
        asyncio.timeout(10),
    ):
        if failure == "gateway_timeout":
            monkeypatch.setattr("app.services.processing.GATEWAY_TIMEOUT", 0.1)
        owner_pid = await owner.scalar(text("select pg_backend_pid()"))
        task = asyncio.create_task(PaymentProcessor(owner, WaitingGateway(settings.gateway), n).handle(event))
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
                        await PaymentProcessor(other, gateway(), n).handle(event)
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
        await PaymentProcessor(other, gateway(), n).handle(event)
        async with session_factory() as fresh:
            persisted = await fresh.get(Payment, payment_id)
            assert persisted is not None
            assert persisted.status is PaymentStatus.SUCCEEDED


@pytest.mark.parametrize("server_committed", [True, False])
async def test_unknown_commit_outcome_is_resolved_on_redelivery(
    session_factory, monkeypatch, server_committed: bool
) -> None:
    async with session_factory() as setup:
        payment_id = (await make_payment(setup, metadata={"force": "succeed"})).id
    calls = 0

    class CountingGateway(PaymentGatewayEmulator):
        async def charge(self, payment: Payment) -> ChargeResult:
            nonlocal calls
            calls += 1
            return await super().charge(payment)

    async with session_factory() as owner, session_factory() as fresh, notifier(ok) as n:
        actual_commit = owner.commit

        async def lose_commit_reply() -> None:
            if server_committed:
                await actual_commit()
            raise TimeoutError("simulated missing commit response")

        monkeypatch.setattr(owner, "commit", lose_commit_reply)
        controlled = CountingGateway(GatewaySettings(min_delay=0, max_delay=0))
        event = PaymentCreatedEvent(payment_id=payment_id)
        if server_committed:
            assert not await PaymentProcessor(owner, controlled, n).handle(event)
        else:
            with pytest.raises(TimeoutError):
                await PaymentProcessor(owner, controlled, n).handle(event)
        await PaymentProcessor(fresh, controlled, n).handle(event)
        persisted = await fresh.get(Payment, payment_id)
        assert persisted is not None
        assert persisted.status is PaymentStatus.SUCCEEDED
        assert persisted.webhook_status is (WebhookStatus.PENDING if server_committed else WebhookStatus.DELIVERED)
        assert calls == (1 if server_committed else 2)


async def test_webhook_retries_then_delivers(session) -> None:
    payment = await make_payment(session, metadata={"force": "succeed"})
    attempts = []

    def flaky(request: httpx.Request) -> httpx.Response:
        attempts.append(1)
        return httpx.Response(500 if len(attempts) < 3 else 200)

    async with notifier(flaky) as n:
        await PaymentProcessor(session, gateway(), n).handle(PaymentCreatedEvent(payment_id=payment.id))
    await session.refresh(payment)
    assert len(attempts) == 3
    assert payment.webhook_status is WebhookStatus.DELIVERED
    assert payment.webhook_attempts == 3


async def test_webhook_failure_does_not_rollback_payment(session) -> None:
    payment = await make_payment(session, metadata={"force": "succeed"})
    async with notifier(lambda r: httpx.Response(500)) as n:
        await PaymentProcessor(session, gateway(), n).handle(PaymentCreatedEvent(payment_id=payment.id))
    await session.refresh(payment)
    assert payment.status is PaymentStatus.SUCCEEDED
    assert payment.webhook_status is WebhookStatus.FAILED
    assert payment.webhook_error


async def test_webhook_signature(session) -> None:

    payment = await make_payment(session, metadata={"force": "succeed"})
    signature = ""
    raw_body = b""

    def capture(request: httpx.Request) -> httpx.Response:
        nonlocal signature, raw_body
        signature = request.headers["X-Signature"]
        raw_body = request.content
        return httpx.Response(200)

    async with notifier(capture) as n:
        await PaymentProcessor(session, gateway(), n).handle(PaymentCreatedEvent(payment_id=payment.id))

    expected = hmac.new(settings.webhook.secret.encode(), raw_body, hashlib.sha256).hexdigest()
    assert signature == f"sha256={expected}"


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
