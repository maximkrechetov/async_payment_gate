import asyncio
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from alembic.config import Config
from sqlalchemy import func, select, text, update
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from testcontainers.postgres import PostgresContainer

from alembic import command
from app.core.config import PostgresSettings
from app.db.models import Payment, PaymentStatus, WebhookDelivery, WebhookDeliveryState, WebhookOutcome, WebhookStatus
from app.repositories.webhook_deliveries import claim_due, complete_delivery, dispatch_payload, enqueue_delivery
from app.schemas.payments import PaymentCreate
from app.services.payments import PaymentService

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[1]


async def _terminal_payment(session_factory: async_sessionmaker[AsyncSession], *, max_attempts: int | None = 3) -> UUID:
    async with session_factory() as session:
        result = await PaymentService(session).create(
            PaymentCreate(amount="19.95", currency="USD", webhook_url="http://receiver.test/hook"),
            str(uuid4()),
        )
        payment = result.payment
        payment.status = PaymentStatus.SUCCEEDED
        payment.processed_at = await session.scalar(select(func.clock_timestamp()))
        if max_attempts is not None:
            enqueue_delivery(session, payment.id, max_attempts, 1)
        await session.commit()
        return payment.id


async def _make_due(session_factory: async_sessionmaker[AsyncSession], payment_id: UUID) -> None:
    async with session_factory.begin() as session:
        await session.execute(
            update(WebhookDelivery)
            .where(WebhookDelivery.payment_id == payment_id)
            .values(available_at=func.clock_timestamp() - text("interval '60 seconds'"))
        )


async def test_job_claim_skips_locked_rows_and_preserves_legacy_rows(session_factory) -> None:
    first = await _terminal_payment(session_factory)
    second = await _terminal_payment(session_factory)
    legacy = await _terminal_payment(session_factory, max_attempts=None)
    await _make_due(session_factory, first)
    locked = asyncio.Event()
    release = asyncio.Event()

    async def hold_first() -> None:
        async with session_factory.begin() as session:
            claim = await claim_due(session, uuid4(), 30)
            assert claim is not None and claim.payment_id == first
            locked.set()
            await release.wait()

    async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
        tasks.create_task(hold_first())
        await locked.wait()
        try:
            async with session_factory.begin() as session:
                claim = await claim_due(session, uuid4(), 30)
                assert claim is not None and claim.payment_id == second
            async with session_factory.begin() as session:
                assert await claim_due(session, uuid4(), 30) is None
        finally:
            release.set()

    async with session_factory() as observer:
        for payment_id in (first, second):
            job = await observer.get(WebhookDelivery, payment_id)
            payment = await observer.get(Payment, payment_id)
            assert job is not None and payment is not None
            assert job.reserved_attempts == payment.webhook_attempts == 1
        assert await observer.get(WebhookDelivery, legacy) is None
        original = await observer.get(Payment, legacy)
        assert original is not None and original.webhook_attempts == 0


async def test_expired_reservations_fence_stale_completion_and_recover_final_attempt(session_factory) -> None:
    payment_id = await _terminal_payment(session_factory, max_attempts=2)
    async with session_factory.begin() as session:
        original = await claim_due(session, uuid4(), 30)
    assert original is not None
    async with session_factory.begin() as session:
        request = await dispatch_payload(session, original, 15)
        assert request is not None and request.payload.payment_id == payment_id

    await _make_due(session_factory, payment_id)
    async with session_factory.begin() as session:
        assert await dispatch_payload(session, original, 15) is None
        assert not await complete_delivery(session, original, WebhookOutcome.SUCCESS)
        assert await claim_due(session, uuid4(), 30) is None
    async with session_factory() as observer:
        recovered = await observer.get(WebhookDelivery, payment_id)
        assert recovered is not None
        assert recovered.state == WebhookDeliveryState.PENDING
        assert recovered.last_outcome == WebhookOutcome.UNKNOWN
        assert recovered.reserved_attempts == 1

    async with session_factory.begin() as session:
        replacement = await claim_due(session, uuid4(), 30)
        assert replacement is not None and replacement.token != original.token
    async with session_factory.begin() as session:
        assert not await complete_delivery(session, original, WebhookOutcome.SUCCESS)

    await _make_due(session_factory, payment_id)

    async def recover_final() -> None:
        async with session_factory.begin() as session:
            assert await claim_due(session, uuid4(), 30) is None

    async with asyncio.timeout(10):
        await asyncio.gather(recover_final(), recover_final())
    async with session_factory.begin() as session:
        assert not await complete_delivery(session, replacement, WebhookOutcome.SUCCESS)
        job = await session.get(WebhookDelivery, payment_id)
        payment = await session.get(Payment, payment_id)
        assert job is not None and payment is not None
        assert job.state == WebhookDeliveryState.FAILED
        assert job.last_outcome == WebhookOutcome.UNKNOWN
        assert job.owner_token is None and job.available_at is None and job.finished_at is not None
        assert payment.webhook_status is WebhookStatus.FAILED
        assert job.reserved_attempts == payment.webhook_attempts == 2
        assert payment.webhook_error == "delivery_lease_expired"
        assert payment.status is PaymentStatus.SUCCEEDED


@pytest.mark.parametrize(
    ("outcome", "error"),
    [(WebhookOutcome.POLICY_REJECTED, "destination_blocked"), (WebhookOutcome.RESOLUTION_FAILED, "dns_no_address")],
)
@pytest.mark.parametrize("prior", [None, WebhookOutcome.UNKNOWN, WebhookOutcome.UNSUCCESSFUL])
async def test_terminal_destination_result_preserves_reservations(session_factory, outcome, error, prior) -> None:
    payment_id = await _terminal_payment(session_factory)
    original = None
    if prior is not None:
        async with session_factory.begin() as session:
            original = await claim_due(session, uuid4(), 30)
        assert original is not None
        code = "dns_unavailable" if prior is WebhookOutcome.UNSUCCESSFUL else "http_transport_error"
        async with session_factory.begin() as session:
            assert await complete_delivery(session, original, prior, code)
        async with session_factory() as session:
            payment = await session.get(Payment, payment_id)
            job = await session.get(WebhookDelivery, payment_id)
            assert job.last_outcome == prior and job.state == WebhookDeliveryState.PENDING
            assert payment.webhook_status is WebhookStatus.PENDING and payment.webhook_error == code
            assert payment.webhook_attempts == job.reserved_attempts == 1
        await _make_due(session_factory, payment_id)
    async with session_factory.begin() as session:
        reservation = await claim_due(session, uuid4(), 30)
    assert reservation is not None
    async with session_factory.begin() as session:
        if original is not None:
            assert not await complete_delivery(session, original, outcome, error)
        assert await complete_delivery(session, reservation, outcome, error)
    async with session_factory.begin() as session:
        assert not await complete_delivery(session, reservation, WebhookOutcome.SUCCESS)
        assert await claim_due(session, uuid4(), 30) is None
        job = await session.get(WebhookDelivery, payment_id)
        payment = await session.get(Payment, payment_id)
        assert job.last_outcome == outcome and job.state == WebhookDeliveryState.FAILED
        assert job.owner_token is None and job.available_at is None and job.finished_at is not None
        assert payment.webhook_attempts == job.reserved_attempts == (1 if prior is None else 2)
        assert job.max_attempts == 3 and payment.status is PaymentStatus.SUCCEEDED
        assert payment.webhook_status is WebhookStatus.FAILED
        assert payment.webhook_error == error and payment.webhook_delivered_at is None


def test_webhook_migration_upgrade_and_disposable_downgrade_preserve_records(monkeypatch) -> None:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "alembic"))
    payment_id, event_id = uuid4(), uuid4()

    async def verify_and_seed(dsn: URL, phase: str) -> None:
        engine = create_async_engine(dsn)
        try:
            async with engine.begin() as conn:
                if phase == "legacy":
                    await conn.execute(
                        text(
                            "INSERT INTO payments (id,amount,currency,idempotency_key,webhook_url,status) "
                            "VALUES (:id,19.95,'USD','legacy-1','http://receiver.test','succeeded')"
                        ),
                        {"id": payment_id},
                    )
                    await conn.execute(
                        text(
                            "INSERT INTO outbox (id,event_type,routing_key,payment_id,payload) "
                            "VALUES (:event,'payment.created','payment.created',:payment,'{}'::jsonb)"
                        ),
                        {"event": event_id, "payment": payment_id},
                    )
                assert (
                    await conn.scalar(text("SELECT amount::text FROM payments WHERE id=:id"), {"id": payment_id})
                    == "19.95"
                )
                assert (
                    await conn.scalar(text("SELECT payment_id FROM outbox WHERE id=:id"), {"id": event_id})
                    == payment_id
                )
                if phase == "legacy":
                    return
                if phase == "downgraded":
                    assert await conn.scalar(text("SELECT to_regclass('webhook_deliveries') IS NULL"))
                    return

                assert await conn.scalar(text("SELECT count(*) FROM webhook_deliveries")) == 0
                assert (
                    await conn.scalar(
                        text(
                            "SELECT count(*) FROM pg_indexes WHERE indexname='ix_webhook_deliveries_available'"
                            " AND indexdef LIKE '%WHERE%'"
                        )
                    )
                    == 1
                )
                args = {"id": payment_id}
                invalid_rows = (
                    ("max_attempts,base_delay_seconds", "0,1", "ck_webhook_deliveries_budget"),
                    ("max_attempts,base_delay_seconds", "3,'NaN'", "ck_webhook_deliveries_delay"),
                    (
                        "max_attempts,base_delay_seconds,state,reserved_attempts,finished_at,available_at",
                        "3,1,'failed',3,clock_timestamp(),NULL",
                        "ck_webhook_deliveries_shape",
                    ),
                )
                for columns, values, constraint in invalid_rows:
                    with pytest.raises(IntegrityError, match=constraint):
                        async with conn.begin_nested():
                            await conn.execute(
                                text(f"INSERT INTO webhook_deliveries(payment_id,{columns}) VALUES (:id,{values})"),
                                args,
                            )
                insert = text(
                    "INSERT INTO webhook_deliveries(payment_id,max_attempts,base_delay_seconds) VALUES (:id,3,1)"
                )
                await conn.execute(insert, args)
                with pytest.raises(IntegrityError, match="pk_webhook_deliveries"):
                    async with conn.begin_nested():
                        await conn.execute(insert, args)
                with pytest.raises(IntegrityError, match="fk_webhook_deliveries_payment_id"):
                    async with conn.begin_nested():
                        await conn.execute(text("DELETE FROM payments WHERE id=:id"), args)
        finally:
            await engine.dispose()

    async def snapshot(dsn: URL, phase: str = "") -> str:
        engine = create_async_engine(dsn)
        try:
            async with engine.begin() as conn:
                if phase == "claim":
                    await conn.execute(
                        text(
                            "UPDATE webhook_deliveries SET state='in_flight',reserved_attempts=2,"
                            "owner_token=gen_random_uuid(),last_outcome='unknown'"
                        )
                    )
                if phase == "reject":
                    for mutation in (
                        "state='pending',owner_token=NULL,last_outcome='policy_rejected'",
                        "last_outcome='resolution_failed'",
                        "state='failed',owner_token=NULL,available_at=NULL,finished_at=now()",
                        "state='failed',owner_token=NULL,available_at=NULL,finished_at=now(),"
                        "reserved_attempts=0,last_outcome='policy_rejected'",
                    ):
                        with pytest.raises(IntegrityError, match="ck_webhook_deliveries_shape"):
                            async with conn.begin_nested():
                                await conn.execute(text(f"UPDATE webhook_deliveries SET {mutation}"))
                    await conn.execute(
                        text(
                            "UPDATE webhook_deliveries SET state='failed',owner_token=NULL,available_at=NULL,"
                            "finished_at=now(),last_outcome='policy_rejected'"
                        )
                    )
                value = await conn.scalar(text("SELECT row_to_json(w)::text FROM webhook_deliveries w"))
                assert isinstance(value, str)
                return value
        finally:
            await engine.dispose()

    with PostgresContainer("postgres:18-alpine") as container:
        dsn = make_url(container.get_connection_url()).set(drivername="postgresql+asyncpg")
        for name, value in {
            "POSTGRES_HOST": dsn.host,
            "POSTGRES_PORT": dsn.port,
            "POSTGRES_USER": dsn.username,
            "POSTGRES_PASSWORD": dsn.password,
            "POSTGRES_DB": dsn.database,
        }.items():
            assert value is not None
            monkeypatch.setenv(name, str(value))
        assert make_url(PostgresSettings().dsn) == dsn
        command.upgrade(config, "0001_initial")
        asyncio.run(verify_and_seed(dsn, "legacy"))
        command.upgrade(config, "0002_webhook_deliveries")
        asyncio.run(verify_and_seed(dsn, "upgraded"))
        original = asyncio.run(snapshot(dsn, "claim"))
        command.upgrade(config, "0003_webhook_destination_policy")
        assert asyncio.run(snapshot(dsn)) == original
        command.downgrade(config, "0002_webhook_deliveries")
        assert asyncio.run(snapshot(dsn)) == original
        command.downgrade(config, "0001_initial")
        asyncio.run(verify_and_seed(dsn, "downgraded"))
        command.upgrade(config, "0003_webhook_destination_policy")
        asyncio.run(verify_and_seed(dsn, "upgraded"))
        asyncio.run(snapshot(dsn, "claim"))
        rejected = asyncio.run(snapshot(dsn, "reject"))
        with pytest.raises(RuntimeError, match="invalidate terminal webhook outcomes"):
            command.downgrade(config, "0002_webhook_deliveries")
        assert asyncio.run(snapshot(dsn)) == rejected
