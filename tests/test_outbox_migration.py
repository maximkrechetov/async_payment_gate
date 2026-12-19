import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from alembic.config import Config
from sqlalchemy import event, text
from sqlalchemy.engine import URL, Engine, make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from testcontainers.postgres import PostgresContainer

from alembic import command
from app.core.config import PostgresSettings

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[1]
PARENT = "0003_webhook_destination_policy"
HEAD = "0004_outbox_quarantine"


@asynccontextmanager
async def _transaction(dsn: URL) -> AsyncIterator[AsyncConnection]:
    engine = create_async_engine(dsn)
    try:
        async with asyncio.timeout(30), engine.begin() as conn:
            yield conn
    finally:
        await engine.dispose()


async def _schema(conn: AsyncConnection, revision: str):
    assert await conn.scalar(text("SELECT version_num FROM alembic_version")) == revision
    labels = await conn.scalar(text("SELECT enum_range(NULL::outbox_status)::text"))
    assert labels == ("{pending,published}" if revision == PARENT else "{pending,published,quarantined}")
    constraints: dict[str, str] = dict(
        (
            await conn.execute(
                text(
                    "SELECT conname,pg_get_constraintdef(oid) FROM pg_constraint "
                    "WHERE conrelid IN ('outbox'::regclass, to_regclass('outbox_redrives')) AND convalidated"
                )
            )
        ).all()
    )
    status = constraints["ck_outbox_ck_outbox_outbox_status"]
    assert "pending" in status and "published" in status
    assert "ON DELETE CASCADE" in constraints["fk_outbox_payment_id_payments"]
    indexes: dict[str, str] = dict(
        (
            await conn.execute(
                text("SELECT indexname,indexdef FROM pg_indexes WHERE tablename IN ('outbox','outbox_redrives')")
            )
        ).all()
    )
    assert "(payment_id)" in indexes["ix_outbox_payment_id"]
    assert "(status, available_at)" in indexes["ix_outbox_pending"]
    assert "WHERE (status = 'pending'::outbox_status)" in indexes["ix_outbox_pending"]
    columns = (
        await conn.execute(
            text(
                "SELECT table_name,column_name,column_default,is_nullable FROM information_schema.columns "
                "WHERE table_schema=current_schema() AND table_name IN ('outbox','outbox_redrives') ORDER BY 1,2"
            )
        )
    ).all()
    if revision == HEAD:
        assert "quarantined" in status and "text" in status
        assert constraints["pk_outbox_redrives"] == "PRIMARY KEY (request_id)"
        assert constraints["uq_outbox_redrives_outbox_id"] == "UNIQUE (outbox_id, generation)"
        assert all(nullable == "NO" for table, _, _, nullable in columns if table == "outbox_redrives")
    else:
        assert "quarantined" not in status and "pk_outbox_redrives" not in constraints
        assert all(table == "outbox" and column != "publication_uncertain" for table, column, _, _ in columns)
    return constraints, indexes, columns


async def test_fresh_outbox_upgrade(engine):
    # The existing pg_dsn fixture migrates an empty PostgreSQL database directly to head.
    async with engine.begin() as conn:
        await _schema(conn, HEAD)
        print("PostgreSQL", await conn.scalar(text("SHOW server_version")), "fresh head verified")


async def _seed(dsn: URL):
    async with _transaction(dsn) as conn:
        await conn.execute(
            text(
                "INSERT INTO payments(id,amount,currency,idempotency_key,webhook_url,status) "
                "SELECT gen_random_uuid(),19.95,'USD',k,'http://receiver.test',"
                "(CASE WHEN k='pending' THEN 'pending' ELSE 'succeeded' END)::payment_status "
                "FROM (VALUES ('pending'),('claimed'),('rejected')) AS keys(k)"
            )
        )
        await conn.execute(
            text(
                "INSERT INTO webhook_deliveries(payment_id,max_attempts,base_delay_seconds,state,reserved_attempts,"
                "owner_token,available_at,last_outcome,finished_at) "
                "SELECT id,3,1,'in_flight',1,gen_random_uuid(),now(),NULL,NULL FROM payments "
                "WHERE idempotency_key='claimed'"
            )
        )
        await conn.execute(
            text(
                "INSERT INTO webhook_deliveries(payment_id,max_attempts,base_delay_seconds,state,reserved_attempts,"
                "available_at,last_outcome,finished_at) "
                "SELECT id,3,1,'failed',1,NULL,'policy_rejected',now() FROM payments WHERE idempotency_key='rejected'"
            )
        )
        await conn.execute(
            text(
                "INSERT INTO outbox(id,payment_id,event_type,routing_key,payload,status,attempts,"
                "available_at,published_at) "
                "SELECT gen_random_uuid(),id,'payment.created','payments.new',jsonb_build_object('payment_id',id,"
                "'event_id',gen_random_uuid(),'attempt',1,'occurred_at',now()),"
                "(CASE WHEN k=3 THEN 'published' ELSE 'pending' END)::outbox_status,k,"
                "now()+k*interval '1 second', CASE WHEN k=3 THEN now() END FROM payments "
                "CROSS JOIN (VALUES (0),(3),(1024),(2147483647)) AS counts(k) WHERE idempotency_key='pending'"
            )
        )


async def _snapshot(dsn: URL, revision: str):
    async with _transaction(dsn) as conn:
        schema = await _schema(conn, revision)
        data = {}
        for table in ("payments", "webhook_deliveries", "outbox"):
            data[table] = (await conn.scalars(text(f"SELECT to_jsonb(t) FROM {table} t ORDER BY 1"))).all()
        audit = []
        if revision == HEAD:
            audit = list(await conn.scalars(text("SELECT to_jsonb(r) FROM outbox_redrives r ORDER BY 1")))
        return schema, data, audit


async def _check_expanded_data(dsn: URL, legacy):
    _, data, audit = await _snapshot(dsn, HEAD)
    assert not audit and len(data["outbox"]) == 4
    for row in data["outbox"]:
        assert row.pop("publication_uncertain") is True
        assert row.pop("redrive_generation") == 0
        assert row.pop("quarantine_reason") is row.pop("quarantined_at") is None
    assert data == legacy
    async with _transaction(dsn) as conn:
        fresh = (
            await conn.execute(
                text(
                    "INSERT INTO outbox(id,payment_id,event_type,routing_key,payload) "
                    "SELECT gen_random_uuid(),id,'payment.created','payments.new','{}' FROM payments "
                    "WHERE idempotency_key='pending' RETURNING status,attempts,publication_uncertain,redrive_generation"
                )
            )
        ).one()
        assert tuple(fresh) == ("pending", 0, False, 0)
        await conn.execute(
            text(
                "UPDATE outbox SET status='quarantined',quarantined_at=clock_timestamp(),"
                "quarantine_reason='limit_reached',last_error='publish_unknown' WHERE attempts=1024"
            )
        )
        for mutation in (
            "redrive_generation=-1",
            "attempts=-1",
            "attempts=0",
            "last_error=NULL",
            "last_error='private'",
            "quarantined_at=NULL",
            "quarantine_reason=NULL",
            "quarantine_reason='bad'",
            "published_at=now()",
            "status='pending'",
            "status='published'",
        ):
            with pytest.raises(IntegrityError, match="ck_outbox_"):
                async with conn.begin_nested():
                    await conn.execute(text(f"UPDATE outbox SET {mutation} WHERE status='quarantined'"))

        receipt = (
            "INSERT INTO outbox_redrives(request_id,outbox_id,event_id,generation,failure_count,"
            "quarantined_at,quarantine_reason,last_failure_code,publication_uncertain,reason) "
            "SELECT gen_random_uuid(),id,(payload->>'event_id')::uuid,0,attempts,quarantined_at,"
            "quarantine_reason,last_error,publication_uncertain,'manual_reconciliation' FROM outbox "
            "WHERE status='quarantined'"
        )
        await conn.execute(text(receipt))
        with pytest.raises(IntegrityError, match="uq_outbox_redrives_outbox_id"):
            async with conn.begin_nested():
                await conn.execute(text(receipt))
        for mutation in (
            "generation=-1",
            "generation=9223372036854775807",
            "failure_count=0",
            "reason='unknown'",
            "last_failure_code='private'",
            "quarantine_reason='other'",
        ):
            with pytest.raises(IntegrityError, match="ck_outbox_redrives_"):
                async with conn.begin_nested():
                    await conn.execute(text(f"UPDATE outbox_redrives SET {mutation}"))
        assert await conn.scalar(text("SELECT db_role=current_user AND redriven_at IS NOT NULL FROM outbox_redrives"))


async def _check_cascade(dsn: URL, audit):
    async with _transaction(dsn) as conn:
        await conn.execute(text("DELETE FROM payments WHERE idempotency_key='pending'"))
        assert await conn.scalar(text("SELECT count(*) FROM outbox")) == 0
        assert (await conn.scalars(text("SELECT to_jsonb(r) FROM outbox_redrives r"))).all() == audit


def test_populated_upgrade_atomicity_and_downgrade_refusal(monkeypatch):
    cfg = Config(str(ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(ROOT / "alembic"))
    # The session fixture has already upgraded. Use an independent database for the historical starting point.
    with PostgresContainer("postgres:18-alpine") as container:
        dsn = make_url(container.get_connection_url()).set(drivername="postgresql+asyncpg")
        for key, value in {
            "POSTGRES_HOST": dsn.host,
            "POSTGRES_PORT": dsn.port,
            "POSTGRES_USER": dsn.username,
            "POSTGRES_PASSWORD": dsn.password,
            "POSTGRES_DB": dsn.database,
        }.items():
            assert value is not None
            monkeypatch.setenv(key, str(value))
        assert make_url(PostgresSettings().dsn) == dsn
        command.upgrade(cfg, PARENT)
        asyncio.run(_seed(dsn))
        original = asyncio.run(_snapshot(dsn, PARENT))

        def fail_stamp(conn, cursor, statement, parameters, context, executemany):
            if statement.startswith("UPDATE alembic_version SET"):
                raise RuntimeError("Injected failure after DDL")

        event.listen(Engine, "before_cursor_execute", fail_stamp)
        try:
            with pytest.raises(RuntimeError, match="Injected failure after DDL"):
                command.upgrade(cfg, HEAD)
        finally:
            event.remove(Engine, "before_cursor_execute", fail_stamp)
        assert asyncio.run(_snapshot(dsn, PARENT)) == original

        command.upgrade(cfg, HEAD)
        asyncio.run(_check_expanded_data(dsn, original[1]))
        upgraded = asyncio.run(_snapshot(dsn, HEAD))
        assert len(upgraded[2]) == 1

        def forbid_ddl(conn, cursor, statement, parameters, context, executemany):
            assert not statement.lstrip().upper().startswith(("ALTER ", "CREATE ", "DROP ", "TRUNCATE "))

        event.listen(Engine, "before_cursor_execute", forbid_ddl)
        try:
            with pytest.raises(RuntimeError, match="irreversible"):
                command.downgrade(cfg, PARENT)
        finally:
            event.remove(Engine, "before_cursor_execute", forbid_ddl)
        assert asyncio.run(_snapshot(dsn, HEAD)) == upgraded
        asyncio.run(_check_cascade(dsn, upgraded[2]))
