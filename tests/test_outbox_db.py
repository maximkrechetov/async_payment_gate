import asyncio
import json
import logging
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import aio_pika
import pytest
from faststream.rabbit import RabbitBroker
from pamqp.commands import Basic
from sqlalchemy import delete, event, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session

from app import outbox_worker as relay
from app.core.config import OutboxSettings, settings
from app.db.models import Outbox, OutboxRedrive, OutboxStatus, Payment, PaymentStatus, WebhookDelivery
from app.repositories.outbox import OutboxRepository
from app.schemas.payments import PaymentCreate
from app.services.payments import PaymentService
from scripts.outbox_admin import execute

pytestmark = pytest.mark.integration


async def create_row(factory: async_sessionmaker[AsyncSession]) -> Outbox:
    async with factory() as session:
        data = PaymentCreate(amount="10.00", currency="EUR", metadata={}, webhook_url="http://receiver.test/hook")
        result = await PaymentService(session).create(data, str(uuid4()))
        row = await session.scalar(select(Outbox).where(Outbox.payment_id == result.payment.id))
        assert row
        return row


async def read_row(factory: async_sessionmaker[AsyncSession], original: Outbox) -> Outbox:
    async with factory() as session:
        row = await session.get(Outbox, original.id)
        assert row and row.payload == original.payload and row.routing_key == original.routing_key
        assert row.payment_id == original.payment_id and row.event_type == original.event_type
        payment = await session.get(Payment, row.payment_id)
        assert payment and payment.status == PaymentStatus.PENDING and payment.attempts == 0
        return row


async def make_due(factory, original) -> None:
    async with factory.begin() as session:
        row = await session.get(Outbox, original.id)
        assert row
        if row.status == OutboxStatus.PENDING:
            row.available_at = datetime(2000, 1, 1, tzinfo=UTC)


class BrokerStub:
    def __init__(self, publish: Any) -> None:
        self.publish = publish
        self.is_closed = False

    async def connect(self):
        return self

    async def close(self) -> None:
        self.is_closed = True

    async def stop(self):
        await self.close()


def configure(monkeypatch, n, publish) -> None:
    monkeypatch.setattr(settings, "outbox", OutboxSettings(_env_file=None, max_failures=n))
    monkeypatch.setattr(relay._Generation, "broker_factory", lambda *a, **kw: BrokerStub(publish))


@pytest.mark.parametrize("n", [1, 20, 100])
async def test_committed_failure_limit(session_factory, monkeypatch, n):
    async with asyncio.timeout(90):
        poison = await create_row(session_factory)
        neighbor = await create_row(session_factory)
        seen = []

        async def publish(event, **kwargs):
            seen.append((kwargs["message_id"], event.model_dump(mode="json")))
            if kwargs["message_id"] == str(poison.id):
                raise ConnectionError("controlled failure")
            return Basic.Ack(delivery_tag=1)

        configure(monkeypatch, n, publish)
        for k in range(1, n + 1):
            await relay.publish_batch()
            row = await read_row(session_factory, poison)
            assert row.attempts == k and row.published_at is None
            if k < n:
                assert row.status == OutboxStatus.PENDING
            await make_due(session_factory, poison)
        boundary = row.status.value
        await relay.publish_batch()
        final = await read_row(session_factory, poison)
        healthy = await read_row(session_factory, neighbor)
        assert healthy.status == OutboxStatus.PUBLISHED and healthy.attempts == 0
        assert seen.count((str(neighbor.id), neighbor.payload)) == 1
        calls = seen.count((str(poison.id), poison.payload))
        assert len(seen) == calls + 1
        print(
            f"N={n} boundary={boundary} calls={calls} durable={final.status.value}/{final.attempts} neighbor=published"
        )
        assert calls == n
        assert boundary == final.status.value == "quarantined" and final.attempts == n
        assert final.last_error and final.published_at is None
        restored = AsyncMock()
        configure(monkeypatch, n, restored)
        assert await relay.publish_batch() == 0
        restored.assert_not_awaited()


async def seed(factory, original, **fields) -> None:
    async with factory.begin() as s:
        await s.execute(update(Outbox).where(Outbox.id == original.id).values(**fields))


@pytest.mark.parametrize("c", [20, 21, 1024, 1025, 2147483647])
@pytest.mark.parametrize("year", [2000, 2099], ids=["due", "future"])
async def test_exhausted_legacy(session_factory, monkeypatch, c, year):
    row = await create_row(session_factory)
    await seed(session_factory, row, attempts=c, available_at=datetime(year, 1, 1, tzinfo=UTC))
    publish = AsyncMock()
    configure(monkeypatch, 20, publish)
    monkeypatch.setattr(relay, "stored_event", lambda *_: pytest.fail("validated exhausted row"))
    monkeypatch.setattr(relay, "exponential_delay", lambda *_: pytest.fail("calculated exhausted delay"))
    assert await relay.publish_batch() == 1
    parked = await read_row(session_factory, row)
    assert parked.status == OutboxStatus.QUARANTINED
    assert parked.attempts == c and parked.quarantine_reason == "limit_reached"
    assert parked.available_at == datetime(year, 1, 1, tzinfo=UTC) and parked.published_at is None
    assert parked.last_error == "limit_reached" and not parked.publication_uncertain
    configure(monkeypatch, 100, publish)
    assert await relay.publish_batch() == 0
    publish.assert_not_awaited()


async def test_configuration_change_and_success(session_factory, monkeypatch):
    earlier, later = await create_row(session_factory), await create_row(session_factory)
    await seed(session_factory, earlier, attempts=19)
    await seed(
        session_factory, later, attempts=19, available_at=datetime(2099, 1, 1, tzinfo=UTC), last_error="publish_failed"
    )
    publish = AsyncMock(return_value=Basic.Ack(delivery_tag=1))
    configure(monkeypatch, 20, publish)
    assert await relay.publish_batch() == 1
    publish.assert_awaited_once()
    published = await read_row(session_factory, earlier)
    assert published.status == OutboxStatus.PUBLISHED and published.attempts == 19
    assert published.published_at and not published.last_error
    configure(monkeypatch, 19, publish)
    assert await relay.publish_batch() == 1
    exhausted = await read_row(session_factory, later)
    assert exhausted.status == OutboxStatus.QUARANTINED
    assert exhausted.last_error == "publish_failed" and exhausted.quarantine_reason == "limit_reached"
    assert (await read_row(session_factory, earlier)).published_at == published.published_at
    publish.assert_awaited_once()
    control = await create_row(session_factory)
    await seed(session_factory, control, attempts=20)
    publish.side_effect = ValueError("in publisher")
    configure(monkeypatch, 100, publish)
    assert await relay.publish_batch() == 1
    still_active = await read_row(session_factory, control)
    assert still_active.attempts == 21 and still_active.status == OutboxStatus.PENDING
    assert still_active.publication_uncertain and still_active.last_error == "publish_unknown"
    assert (await read_row(session_factory, later)).status == OutboxStatus.QUARANTINED
    assert publish.await_count == 2


async def test_restart_budget_and_replay(session_factory, monkeypatch, engine, api):
    path = "/api/v1/payments"
    headers = {"X-API-Key": settings.api_key, "Idempotency-Key": str(uuid4())}
    body = dict(amount="10.00", currency="EUR", metadata={}, webhook_url="http://receiver.test/hook")
    initial = await api.post(path, json=body, headers=headers)
    assert initial.status_code == 202
    publish = AsyncMock(side_effect=ConnectionError("sensitive-placeholder"))
    configure(monkeypatch, 2, publish)
    async with session_factory() as s:
        row = (await s.scalars(select(Outbox))).one()
        assert not row.publication_uncertain
    before = datetime.now(UTC)
    await relay.publish_batch()
    first = await read_row(session_factory, row)
    assert before + timedelta(seconds=1) <= first.available_at <= datetime.now(UTC) + timedelta(seconds=1)
    assert first.attempts == 1 and first.publication_uncertain
    await engine.dispose()
    fresh = async_sessionmaker(engine, expire_on_commit=False, autoflush=False)
    monkeypatch.setattr(relay, "SessionFactory", fresh)
    await make_due(fresh, row)
    await relay.publish_batch()
    await engine.dispose()
    assert await relay.publish_batch() == 0
    final = await read_row(fresh, row)
    assert final.attempts == 2 and final.status == OutboxStatus.QUARANTINED
    assert publish.await_count == 2
    replay = await api.post(path, json=body, headers=headers)
    assert replay.status_code == 202 and replay.json() == initial.json()
    conflict = await api.post(path, json={**body, "amount": "11.00"}, headers=headers)
    assert conflict.status_code == 409 and "X-Idempotent-Replay" not in conflict.headers
    async with fresh() as s:
        assert await s.scalar(select(func.count()).select_from(Outbox)) == 1
        assert await s.scalar(select(func.count()).select_from(WebhookDelivery)) == 0


@pytest.mark.parametrize("cancel", [True, False])
async def test_relay_contention(session_factory, monkeypatch, cancel):
    first = await create_row(session_factory)
    second = await create_row(session_factory)
    await seed(session_factory, first, attempts=1, created_at=datetime(2001, 1, 1, tzinfo=UTC))
    entered, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def publish(event, **kw):
        calls.append(kw["message_id"])
        if kw["message_id"] == str(first.id):
            entered.set()
            await release.wait()
            raise ConnectionError
        return Basic.Ack(delivery_tag=1)

    configure(monkeypatch, 2, publish)
    monkeypatch.setattr(settings, "outbox", OutboxSettings(_env_file=None, max_failures=2, batch_size=1))
    async with asyncio.timeout(10):
        stop = asyncio.Event()
        task = asyncio.create_task(relay.run(stop))
        try:
            await entered.wait()
            stop.set()
            assert await relay.publish_batch() == 1
            assert await relay.publish_batch() == 0
            assert not task.done()
            assert (await read_row(session_factory, first)).attempts == 1
            if cancel:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)
        if cancel:
            assert (await read_row(session_factory, first)).attempts == 1
            assert await relay.publish_batch() == 1
        else:
            assert task.exception() is None
        assert await relay.publish_batch() == 0
        assert calls.count(str(first.id)) == 1 + int(cancel)
        assert calls.count(str(second.id)) == 1
        assert (await read_row(session_factory, first)).attempts == 2
        assert (await read_row(session_factory, second)).status == OutboxStatus.PUBLISHED


def command(row, generation=0, token=None) -> list[str]:
    return [
        "redrive",
        "--outbox-id",
        str(row.id),
        "--generation",
        str(generation),
        "--request-id",
        str(token or uuid4()),
        "--reason",
        "manual_reconciliation",
        "--ack-possible-duplicate",
    ]


async def park(factory, monkeypatch) -> Outbox:
    row = await create_row(factory)
    configure(monkeypatch, 1, AsyncMock(side_effect=ConnectionError("sensitive-placeholder")))
    await relay.publish_batch()
    return row


async def test_inventory_and_generations(session_factory, monkeypatch, capsys, caplog, engine):
    f = session_factory

    async def cli(args, code=0) -> Any:
        assert await execute(args, f) == code
        raw = capsys.readouterr().out
        assert "payload" not in raw and "sensitive-placeholder" not in raw
        return json.loads(raw)

    assert await cli(["count"]) == {"count": 0}
    assert await cli(["list"]) == []
    # The fixture runs Alembic fileConfig in this process, disabling existing loggers.
    monkeypatch.setattr(relay.logger, "disabled", False)
    with caplog.at_level(logging.WARNING, logger=relay.__name__):
        a, b = await park(f, monkeypatch), await park(f, monkeypatch)
    entries = [json.loads(r.message) for r in caplog.records if "outbox_quarantined" in r.message]
    assert len(entries) == 2 and "sensitive-placeholder" not in caplog.text
    assert {e["outbox_id"] for e in entries} == {str(a.id), str(b.id)}
    assert all(e["attempts"] == 1 and e["publication_uncertain"] for e in entries)
    await engine.dispose()
    await seed(f, b, quarantined_at=(await read_row(f, a)).quarantined_at)
    assert await cli(["count"]) == {"count": 2}
    page = await cli(["list", "--limit", "1"])
    cursor = page[0]["quarantined_at"] + "," + page[0]["outbox_id"]
    page += await cli(["list", "--after", cursor])
    assert [r["outbox_id"] for r in page] == sorted([str(a.id), str(b.id)])
    args = command(a)
    for invalid in [
        args[:-1],
        ["list", "--limit", "501"],
        ["list", "--after", "bad"],
        [*args[:8], "broker_restored", args[-1]],
        [*args[:2], str(uuid4()), *args[3:]],
    ]:
        await cli(invalid, 2)
    receipt = await cli(args)
    assert receipt["new_generation"] == 1 and receipt["outbox_id"] == str(a.id)
    assert await cli(["count"]) == {"count": 1}
    await cli(command(a, 1), 2)
    await cli([*args[:2], str(b.id), *args[3:]], 2)
    await cli([*args[:8], "configuration_corrected", args[-1]], 2)
    monkeypatch.setattr(relay, "stored_event", Mock(side_effect=ValueError("local")))
    assert await relay.publish_batch() == 1
    parked = await read_row(f, a)
    assert parked.last_error == "invalid_event" and parked.publication_uncertain
    assert parked.redrive_generation == 1 and parked.attempts == 1
    await cli(command(a), 2)
    await cli(command(a, 1))
    assert await cli(args) == receipt
    reset = await read_row(f, a)
    assert reset.redrive_generation == 2 and reset.attempts == 0 and reset.publication_uncertain
    assert not reset.quarantined_at and not reset.last_error
    async with f() as s:
        receipts = (
            await s.scalars(
                select(OutboxRedrive).where(OutboxRedrive.outbox_id == a.id).order_by(OutboxRedrive.generation)
            )
        ).all()
        assert [r.last_failure_code for r in receipts] == ["publish_unknown", "invalid_event"]
        role = await s.scalar(text("select current_user"))
        assert all(
            r.db_role == role
            and r.publication_uncertain
            and r.failure_count == 1
            and r.quarantined_at
            and str(r.event_id) == a.payload["event_id"]
            for r in receipts
        )
    async with f.begin() as s:
        await s.execute(delete(Payment).where(Payment.id == a.payment_id))
    assert await cli(args) == receipt


@pytest.mark.parametrize("phase", ["rollback", "lost_reply"])
@pytest.mark.parametrize("admin", [False, True])
async def test_commit_boundary(session_factory, monkeypatch, caplog, phase, admin):
    f = session_factory
    row = await park(f, monkeypatch) if admin else await create_row(f)
    publish = AsyncMock(side_effect=ConnectionError("private"))
    configure(monkeypatch, 1, publish)
    monkeypatch.setattr(relay.logger, "disabled", False)
    caplog.clear()

    def fail(session):
        raise RuntimeError("controlled")

    factory = async_sessionmaker(f.kw["bind"], expire_on_commit=False, autoflush=False)
    ident = uuid4()
    args = command(row, token=ident)
    original = AsyncSession.flush
    if phase == "rollback" and admin:

        async def rollback(self, *args, **kw):
            await original(self, *args, **kw)
            raise RuntimeError("after audit flush")

        monkeypatch.setattr(AsyncSession, "flush", rollback)
        assert await execute(args, factory) == 1
        monkeypatch.setattr(AsyncSession, "flush", original)
    else:
        hook = "before_commit" if phase == "rollback" else "after_commit"
        event.listen(Session, hook, fail, once=True)
        try:
            if admin:
                assert await execute(args, factory) == 0
            else:
                monkeypatch.setattr(relay, "SessionFactory", factory)
                with pytest.raises(RuntimeError, match="controlled"):
                    await relay.publish_batch()
        finally:
            event.remove(Session, hook, fail)
    assert f.kw["bind"].pool.checkedout() == 0
    assert "outbox_quarantined" not in caplog.text
    final = await read_row(f, row)
    committed = phase == "lost_reply"
    if admin:
        assert final.redrive_generation == int(committed)
        assert final.attempts == int(not committed)
        async with f() as s:
            assert (await s.get(OutboxRedrive, ident) is not None) == committed
        assert await execute(args, f) == 0
        assert (await read_row(f, row)).redrive_generation == 1
        publish.assert_not_awaited()
    else:
        assert final.publication_uncertain == committed and final.attempts == int(committed)
        assert await relay.publish_batch() == int(not committed)
        assert publish.await_count == 1 + int(not committed)


@pytest.mark.parametrize("same_token", [True, False])
async def test_redrive_contention(session_factory, monkeypatch, same_token):
    f = session_factory
    row = await park(f, monkeypatch)
    first = command(row)
    other = first if same_token else command(row)
    flushed, release = asyncio.Event(), asyncio.Event()
    real = OutboxRepository.redrive
    pid = None

    async def hold(self, req):
        nonlocal pid
        entry = await real(self, req)
        if not flushed.is_set():
            pid = await self._session.scalar(text("select pg_backend_pid()"))
            flushed.set()
            await release.wait()
        return entry

    monkeypatch.setattr(OutboxRepository, "redrive", hold)
    async with asyncio.timeout(10):
        tasks = [asyncio.create_task(execute(first, f))]
        try:
            await flushed.wait()
            tasks.append(asyncio.create_task(execute(other, f)))
            async with f() as s, asyncio.timeout(4):
                while not await s.scalar(
                    text("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE :pid = ANY(pg_blocking_pids(pid)))"),
                    {"pid": pid},
                ):
                    await s.rollback()
            assert await relay.publish_batch() == 0
        finally:
            release.set()
            results = await asyncio.gather(*tasks)
        assert results == [0, 0 if same_token else 2]
        assert (await read_row(f, row)).redrive_generation == 1
        publish = AsyncMock(return_value=Basic.Ack(delivery_tag=1))
        configure(monkeypatch, 1, publish)
        assert await relay.publish_batch() == 1
        publish.assert_awaited_once()
        assert await execute(first, f) == 0
        assert await execute(command(row, 1), f) == 2
        assert (await read_row(f, row)).status == OutboxStatus.PUBLISHED


async def test_cross_row_request_collision(session_factory, monkeypatch):
    f = session_factory
    a, b = await park(f, monkeypatch), await park(f, monkeypatch)
    token = uuid4()
    barrier = asyncio.Barrier(2)
    real = AsyncSession.flush

    async def synchronized(self, *args, **kw):
        if any(isinstance(x, OutboxRedrive) for x in self.new):
            await barrier.wait()
        await real(self, *args, **kw)

    monkeypatch.setattr(AsyncSession, "flush", synchronized)
    async with asyncio.timeout(10):
        codes = await asyncio.gather(*(execute(command(r, token=token), f) for r in (a, b)))
    assert sorted(codes) == [0, 2]
    for code, r in zip(codes, (a, b), strict=True):
        row = await read_row(f, r)
        assert row.redrive_generation == int(code == 0) and row.attempts == int(code != 0)


async def test_ineligible_redrive(session_factory, monkeypatch):
    f = session_factory
    row = await park(f, monkeypatch)
    changes: list[dict[str, Any]] = [
        {"event_type": "other"},
        {"routing_key": "other"},
        *(
            dict(payload={**row.payload, key: value})
            for key, value in [
                ("attempt", True),
                ("attempt", "1"),
                ("attempt", 1.0),
                ("payment_id", str(uuid4())),
                ("event_id", "bad"),
                ("occurred_at", None),
            ]
        ),
    ]
    for change in changes:
        await seed(f, row, **change)
        assert await execute(command(row), f) == 2
        await seed(f, row, **{key: getattr(row, key) for key in change})
    for status, count in ((PaymentStatus.PENDING, 1), (PaymentStatus.FAILED, 0), (PaymentStatus.SUCCEEDED, 1)):
        async with f.begin() as s:
            await s.execute(update(Payment).where(Payment.id == row.payment_id).values(status=status, attempts=count))
        assert await execute(command(row), f) == 2
    async with f() as s:
        assert (
            await s.scalar(select(func.count()).select_from(OutboxRedrive).where(OutboxRedrive.outbox_id == row.id))
            == 0
        )


async def test_cancel_between_lock_and_publish(session_factory, monkeypatch):
    row = await create_row(session_factory)
    publish = AsyncMock(return_value=Basic.Ack(delivery_tag=1))
    configure(monkeypatch, 1, publish)
    locked = asyncio.Event()
    real = OutboxRepository.lock_pending

    async def hold(self, *args):
        rows = await real(self, *args)
        assert [x.id for x in rows] == [row.id]
        locked.set()
        await asyncio.Event().wait()
        return rows

    async with asyncio.timeout(10):
        with monkeypatch.context() as patch:
            patch.setattr(OutboxRepository, "lock_pending", hold)
            task = asyncio.create_task(relay.publish_batch())
            try:
                await locked.wait()
            finally:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        publish.assert_not_awaited()
        stored = await read_row(session_factory, row)
        assert stored.status == OutboxStatus.PENDING and stored.attempts == 0
        assert not stored.publication_uncertain
        assert await relay.publish_batch() == 1
        publish.assert_awaited_once()


async def test_unavailable_receipt_after_commit(session_factory, monkeypatch, capsys):
    row = await park(session_factory, monkeypatch)
    args = command(row)
    real = OutboxRepository.receipt
    lost = False

    def lose_reply(session):
        nonlocal lost
        lost = True
        raise ConnectionError("controlled")

    async def unavailable(self, req):
        if lost:
            raise ConnectionError("controlled")
        return await real(self, req)

    with monkeypatch.context() as patch:
        patch.setattr(OutboxRepository, "receipt", unavailable)
        event.listen(Session, "after_commit", lose_reply, once=True)
        try:
            assert await execute(args, session_factory) == 3
        finally:
            event.remove(Session, "after_commit", lose_reply)
        assert json.loads(capsys.readouterr().out) == {"error": "commit_unknown", "request_id": args[6]}
    assert await execute(args, session_factory) == 0
    assert (await read_row(session_factory, row)).redrive_generation == 1
    assert session_factory.kw["bind"].pool.checkedout() == 0


async def test_phase_and_sticky_unknown_within_generation(session_factory, monkeypatch):
    row = await create_row(session_factory)
    publish = AsyncMock(side_effect=ValueError("same failure"))
    configure(monkeypatch, 2, publish)
    await relay.publish_batch()
    first = await read_row(session_factory, row)
    assert first.attempts == 1 and first.publication_uncertain and first.last_error == "publish_unknown"
    await make_due(session_factory, row)
    monkeypatch.setattr(relay, "stored_event", Mock(side_effect=ValueError("same failure")))
    await relay.publish_batch()
    last = await read_row(session_factory, row)
    assert last.attempts == 2 and last.publication_uncertain and last.quarantine_reason == "invalid_event"
    publish.assert_awaited_once()


@pytest.mark.parametrize("release_mode", ["parallel", "batch", "rollback"])
async def test_relay_neighbor_routing(session_factory, rabbit, monkeypatch, release_mode):
    from app.broker.topology import PAYMENTS_NEW_RK

    f = session_factory
    parallel = release_mode == "parallel"
    monkeypatch.setattr(
        settings, "outbox", OutboxSettings(_env_file=None, max_failures=2, batch_size=1 if parallel else 2)
    )
    first, second = await create_row(f), await create_row(f)
    await seed(f, first, routing_key="unbound", attempts=1, created_at=datetime(2000, 1, 1, tzinfo=UTC))
    first.routing_key = "unbound"
    calls = []
    entered, release = asyncio.Event(), asyncio.Event()
    real = RabbitBroker.publish

    async def observe(broker, event, **kwargs):
        calls.append((broker, kwargs["message_id"]))
        if parallel and kwargs["message_id"] == str(first.id):
            entered.set()
            await release.wait()
        return await real(broker, event, **kwargs)

    monkeypatch.setattr(RabbitBroker, "publish", observe)
    async with asyncio.timeout(30), await aio_pika.connect(rabbit) as conn:
        queue = await (await conn.channel()).get_queue(PAYMENTS_NEW_RK)
        if parallel:
            task = asyncio.create_task(relay.publish_batch())
            try:
                await entered.wait()
                assert await relay.publish_batch() == 1
                assert not task.done()
                assert (await read_row(f, first)).attempts == 1
            finally:
                release.set()
                await asyncio.gather(task, return_exceptions=True)
            assert task.result() == 1
        elif release_mode == "rollback":

            def abort(session):
                raise RuntimeError("batch abort")

            event.listen(Session, "before_commit", abort, once=True)
            try:
                with pytest.raises(RuntimeError, match="batch abort"):
                    await relay.publish_batch()
            finally:
                event.remove(Session, "before_commit", abort)
        else:
            assert await relay.publish_batch() == 2
        assert [mid for _, mid in calls] == [str(first.id), str(second.id)]
        assert (calls[0][0] is not calls[1][0]) == parallel
        await check_delivery(queue, second)
        a, b = await read_row(f, first), await read_row(f, second)
        assert not a.publication_uncertain and not b.publication_uncertain and b.attempts == 0
        if release_mode == "rollback":
            assert a.status == b.status == OutboxStatus.PENDING
            assert a.attempts == 1 and a.last_error is None and b.published_at is None
        else:
            assert a.status == OutboxStatus.QUARANTINED and a.attempts == 2 and a.quarantine_reason == "publish_failed"
            assert b.status == OutboxStatus.PUBLISHED and b.published_at
        print(
            f"neighbor {release_mode} calls=2 delivered=1 first={a.status.value}/{a.attempts} second={b.status.value}/0"
        )


async def check_delivery(queue, row) -> None:
    message = await queue.get(timeout=3)
    assert message.message_id == str(row.id) and json.loads(message.body) == row.payload
    await message.ack()
    assert await queue.get(fail=False, timeout=3) is None


async def test_relay_preserves_historical_publication(session_factory, monkeypatch, capsys, engine):
    f = session_factory

    async def snapshot() -> Any:
        async with f() as s:
            return (await s.execute(text("select * from outbox where id=:id"), {"id": published.id})).one()

    async with asyncio.timeout(20):
        published = await create_row(f)
        await seed(f, published, status=OutboxStatus.PUBLISHED, published_at=datetime.now(UTC))
        before = await snapshot()
        # Audit history intentionally survives the fixture's payment/outbox reset.
        async with f() as s:
            receipts = set(await s.scalars(select(OutboxRedrive.request_id)))
        parked = await park(f, monkeypatch)
        pending = await create_row(f)
        await engine.dispose()
        publish = AsyncMock(return_value=Basic.Ack(delivery_tag=1))
        configure(monkeypatch, 1, publish)
        assert await execute(["count"], f) == 0
        assert json.loads(capsys.readouterr().out) == {"count": 1}
        assert await execute(["list"], f) == 0
        assert [e["outbox_id"] for e in json.loads(capsys.readouterr().out)] == [str(parked.id)]
        assert await execute(command(published), f) == 2
        publish.assert_not_awaited()
        assert await relay.publish_batch() == 1
        publish.assert_awaited_once()
        assert publish.await_args and publish.await_args.kwargs["message_id"] == str(pending.id)
        assert await snapshot() == before
        assert (await read_row(f, published)).status == OutboxStatus.PUBLISHED
        assert (await read_row(f, parked)).status == OutboxStatus.QUARANTINED
        assert (await read_row(f, pending)).status == OutboxStatus.PUBLISHED
        async with f() as s:
            assert set(await s.scalars(select(OutboxRedrive.request_id))) == receipts
        print("historical PUBLISHED unchanged, CLI sends=0 new receipts=0 selected=1")


@pytest.mark.parametrize("mode", ["pre_send", "opaque", "invalid"])
async def test_relay_origin_before_admission(session_factory, monkeypatch, mode):
    f = session_factory
    row = await create_row(f)
    publish = AsyncMock(side_effect=ConnectionError("synthetic"))
    configure(monkeypatch, 2, publish)
    if mode == "pre_send":
        monkeypatch.setattr(relay._Generation, "broker_factory", Mock(side_effect=ConnectionError("synthetic")))
    elif mode == "invalid":
        row.payload = {**row.payload, "payment_id": str(uuid4())}
        await seed(f, row, payload=row.payload)
    async with asyncio.timeout(10):
        assert await relay.publish_batch() == 1
        result = await read_row(f, row)
        assert result.status == OutboxStatus.PENDING and result.attempts == 1 and result.published_at is None
        assert (
            result.last_error
            == {"pre_send": "publish_failed", "opaque": "publish_unknown", "invalid": "invalid_event"}[mode]
        )
        assert result.publication_uncertain == (mode == "opaque")
        assert publish.await_count == int(mode == "opaque")
        print(f"origin {mode} injected calls={publish.await_count} pending/1 uncertain={result.publication_uncertain}")


@pytest.mark.parametrize("misleading", ["closed", "second_success", "second_failure"])
async def test_relay_fatal_close_stops_polling(session_factory, monkeypatch, caplog, misleading):
    f = session_factory
    rows = [await create_row(f) for _ in range(2)]
    monkeypatch.setattr(settings, "outbox", OutboxSettings(_env_file=None, max_failures=1))
    publish = AsyncMock(side_effect=ConnectionError("synthetic"))

    class BadClose(BrokerStub):
        attempts = 0

        async def close(self) -> None:
            self.attempts += 1
            if self.attempts == 1:
                self.is_closed = misleading == "closed"
                raise ConnectionError("synthetic")
            if misleading == "second_failure":
                raise ConnectionError("synthetic")
            self.is_closed = True

    broker = BadClose(publish)
    factory = Mock(return_value=broker)
    monkeypatch.setattr(relay._Generation, "broker_factory", factory)
    monkeypatch.setattr(relay.logger, "disabled", False)
    async with asyncio.timeout(10):
        with pytest.raises(relay.CleanupError):
            await relay.run(asyncio.Event())
        factory.assert_called_once()
        publish.assert_awaited_once()
        assert broker.attempts >= 1
        if misleading != "closed":
            assert broker.attempts == 2
        assert broker.is_closed == (misleading != "second_failure")
        assert "outbox_quarantined" not in caplog.text and "synthetic" not in caplog.text
        assert "cleanup_failed" in caplog.text
        for row in rows:
            await assert_rolled_back(f, row)
        print(f"fatal close injected {misleading} close_calls={broker.attempts} publishes=1 pending/0 x2")


async def assert_rolled_back(f, row) -> None:
    state = await read_row(f, row)
    assert state.status == OutboxStatus.PENDING and state.attempts == 0
    assert not state.publication_uncertain and state.last_error is None and state.published_at is None
    assert state.quarantined_at is None and state.available_at == row.available_at


@pytest.mark.parametrize("phase", ["startup", "publish", "retirement", "no_reply"])
async def test_cancel_during_blocked_retirement(session_factory, rabbit, monkeypatch, phase):
    from app.broker.topology import PAYMENTS_NEW_RK

    f = session_factory
    row = await create_row(f)
    entered, closing, release, rolled_back = [asyncio.Event() for _ in range(4)]
    session_exit = AsyncSession.__aexit__
    cleanup_tasks = []
    sends = []

    async def signal_exit(self, *args):
        await session_exit(self, *args)
        rolled_back.set()

    class GatedBroker(RabbitBroker):
        async def connect(self):
            conn = await super().connect()
            if phase == "startup":
                entered.set()
                await asyncio.Event().wait()
            return conn

        async def publish(self, *a, **kw):
            sends.append(kw["message_id"])
            if phase == "retirement":
                raise ConnectionError
            if phase == "no_reply":
                entered.set()
                await asyncio.Future()
            result = await super().publish(*a, **kw)
            entered.set()
            await asyncio.Event().wait()
            return result

        async def stop(self, *a, **kw):
            current = asyncio.current_task()
            assert current
            cleanup_tasks.append(current)
            closing.set()
            await release.wait()
            await super().stop(*a, **kw)

    monkeypatch.setattr(relay._Generation, "broker_factory", GatedBroker)
    monkeypatch.setattr(AsyncSession, "__aexit__", signal_exit)
    async with asyncio.timeout(30), await aio_pika.connect(rabbit) as conn:
        queue = await (await conn.channel()).get_queue(PAYMENTS_NEW_RK)
        task = asyncio.create_task(relay.run(asyncio.Event()))
        try:
            if phase == "retirement":
                await closing.wait()
            else:
                await entered.wait()
            if phase == "no_reply":
                assert not task.done() and len(sends) == 1
                await assert_rolled_back(f, row)
                assert await queue.get(fail=False, timeout=3) is None
            task.cancel()
            await closing.wait()
            await rolled_back.wait()
            async with f.begin() as s:
                assert await s.get(Outbox, row.id, with_for_update={"nowait": True})
            if phase == "publish":
                await check_delivery(queue, row)
            else:
                assert await queue.get(fail=False, timeout=3) is None
            for _ in range(2):
                task.cancel()
                barrier = asyncio.Event()
                asyncio.get_running_loop().call_soon(barrier.set)
                await barrier.wait()
                assert not task.done()
                assert len(cleanup_tasks) == 1 and not cleanup_tasks[0].done()
        finally:
            release.set()
            if not task.cancelling():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        assert task.cancelled() and all(t.done() and not t.cancelled() for t in cleanup_tasks)
        assert sends == ([] if phase == "startup" else [str(row.id)])
        await assert_rolled_back(f, row)
        print(f"cancel {phase} calls={len(sends)} delivered={int(phase == 'publish')} lock released, cleanup joined P0")


@pytest.mark.parametrize("mode", ["partial", "verified"])
async def test_relay_failed_replacement_rolls_back_batch(session_factory, rabbit, monkeypatch, mode):
    from app.broker.topology import PAYMENTS_NEW_RK

    f = session_factory
    rows = [await create_row(f) for _ in range(3)]
    for i, row in enumerate(rows):
        await seed(f, row, created_at=datetime(2000 + i, 1, 1, tzinfo=UTC))
    generations: list[RabbitBroker] = []
    calls = []

    class FaultBroker(RabbitBroker):
        def __init__(self, *args, **kwargs):
            if generations and mode == "verified":
                raise ConnectionError
            super().__init__(*args, **kwargs)
            generations.append(self)

        async def connect(self):
            conn = await super().connect()
            if len(generations) > 1:
                raise ConnectionError
            return conn

        async def publish(self, *a, **kw):
            calls.append(kw["message_id"])
            if len(calls) > 1:
                raise ConnectionError
            return await super().publish(*a, **kw)

    monkeypatch.setattr(relay._Generation, "broker_factory", FaultBroker)
    async with asyncio.timeout(30), await aio_pika.connect(rabbit) as conn:
        queue = await (await conn.channel()).get_queue(PAYMENTS_NEW_RK)
        if mode == "partial":
            with pytest.raises(relay.CleanupError):
                await relay.run(asyncio.Event())
            assert len(generations) == 2
            for row in rows:
                await assert_rolled_back(f, row)
        else:
            assert await relay.publish_batch() == 3
            a, b, c = [await read_row(f, row) for row in rows]
            assert a.status == OutboxStatus.PUBLISHED and a.attempts == 0 and a.published_at
            assert b.status == c.status == OutboxStatus.PENDING and b.attempts == c.attempts == 1
            assert b.last_error == "publish_unknown" and b.publication_uncertain
            assert c.last_error == "publish_failed" and not c.publication_uncertain
        await check_delivery(queue, rows[0])
        assert calls == [str(row.id) for row in rows[:2]]
        print(f"replacement {mode}: injected after actual ACK, calls=2 delivered=1 rolled_back={mode == 'partial'}")
