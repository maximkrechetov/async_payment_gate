import asyncio
import json
import os
import subprocess
import sys
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
import pytest_asyncio
from aiormq.abc import DeliveredMessage
from faststream.exceptions import AckMessage, NackMessage, RejectMessage, SkipMessage
from faststream.rabbit import RabbitBroker, RabbitMessage
from httpx import ASGITransport, AsyncClient
from pamqp.commands import Basic
from pamqp.header import ContentHeader
from pydantic import ValidationError
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncSession

from app import outbox_worker as relay
from app.core.config import OutboxSettings, settings
from app.core.retry import exponential_delay
from app.db import models
from app.main import create_app
from app.schemas.events import PaymentCreatedEvent
from app.schemas.payments import PaymentCreate

BODY = {
    "amount": "10.5",
    "currency": "RUB",
    "metadata": {"a": 1, "b": 2},
    "webhook_url": "http://example.test/hook",
}


@pytest_asyncio.fixture
async def bare_client():
    async with AsyncClient(transport=ASGITransport(app=create_app()), base_url="http://test") as c:
        yield c


def test_amount_quantized() -> None:
    assert PaymentCreate(**BODY).amount == Decimal("10.50")


@pytest.mark.parametrize("amount", ["0", "-1", "1.005"])
def test_invalid_amount(amount: str) -> None:
    with pytest.raises(ValidationError):
        PaymentCreate(**{**BODY, "amount": amount})


def test_invalid_currency() -> None:
    with pytest.raises(ValidationError):
        PaymentCreate(**{**BODY, "currency": "GBP"})


def test_exponential_backoff() -> None:
    assert [exponential_delay(i, 2.0) for i in (1, 2, 3)] == [2.0, 4.0, 8.0]
    assert exponential_delay(10, 1.0, cap=60.0) == 60.0


async def test_api_key_required(bare_client: AsyncClient) -> None:
    assert (await bare_client.post("/api/v1/payments", json=BODY)).status_code == 401


async def test_idempotency_key_required(bare_client: AsyncClient) -> None:
    resp = await bare_client.post("/api/v1/payments", json=BODY, headers={"X-API-Key": settings.api_key})
    assert resp.status_code == 422


@pytest.mark.parametrize(
    ("outcome", "metadata", "fail_publishes", "expected", "reject"),
    [
        ("ok", {}, 0, [], False),
        ("last_gateway", {}, 0, [], True),
        ("gateway", {"payment-infra-retry-v1": 2}, 0, [(2, 0, 2.0)], False),
        ("gateway", {"payment-infra-retry-v1": 2}, 1, [(2, 0, 2.0)] * 2, False),
        ("database", {}, 0, [(1, 1, 2.0)], False),
        ("database", {}, 1, [(1, 1, 2.0), (1, 1, 0.0)], False),
        ("database", {}, 2, [(1, 1, 2.0), (1, 1, 0.0), (1, 2, 0.0)], False),
        ("database", {"payment-infra-retry-v1": 3}, 0, [], True),
        ("argument", {"payment-infra-retry-v1": 2}, 0, [(1, 3, 8.0)], False),
        ("unknown", {"payment-infra-retry-v1": 2}, 0, [(1, 3, 8.0)], False),
        ("unknown", {"payment-infra-retry-v1": 3}, 0, [], True),
        ("unknown", {}, 2, [(1, 1, 2.0), (1, 1, 0.0), (1, 2, 0.0)], False),
        ("bad_attempt", {}, 0, [], True),
        ("invalid_header", {"payment-infra-retry-v1": True}, 0, [], True),
        ("invalid_header", {"payment-infra-retry-v1": None}, 0, [], True),
        ("invalid_header", {"payment-infra-retry-v1": "1"}, 0, [], True),
        ("invalid_header", {"payment-infra-retry-v1": 4}, 0, [], True),
        ("invalid_header", {"payment-infra-retry-v2": 0}, 0, [], True),
        ("database", {}, 4, [(1, 1, 2.0), (1, 1, 0.0), (1, 2, 0.0), (1, 3, 0.0)], True),
    ],
)
async def test_handler_retry_policy(monkeypatch, outcome, metadata, fail_publishes, expected, reject) -> None:
    from app.broker import handlers
    from app.broker.publisher import RetryPublicationError
    from app.core.exceptions import GatewayUnavailable
    from app.services.processing import InvalidPaymentAttempt

    calls: list[tuple[int, int, float]] = []
    delays: list[float] = []

    class Processor:
        failure_origin = "other"
        cleanup_failed = False

        async def handle(self, event):
            if outcome == "invalid_header":
                pytest.fail("Invalid retry metadata reached the payment processor")
            if outcome == "database":
                raise TimeoutError
            if outcome == "unknown":
                raise RuntimeError("private-sentinel")
            if outcome == "argument":
                raise ArgumentError("private-sentinel")
            if outcome == "gateway":
                self.failure_origin = "committed_gateway_retry"
                raise GatewayUnavailable("gateway unavailable")
            if outcome == "bad_attempt":
                self.failure_origin = "attempt_guard"
                raise InvalidPaymentAttempt("invalid attempt")
            return outcome == "last_gateway"

    class Publisher:
        async def publish_retry(self, event, *, count, delay):
            calls.append((event.attempt, count, delay))
            if len(calls) <= fail_publishes:
                raise RetryPublicationError("publish failed")

    async def record_sleep(delay: float) -> None:
        delays.append(delay)

    monkeypatch.setattr(handlers, "PaymentProcessor", lambda *a, **kw: Processor())
    monkeypatch.setattr(handlers, "publisher", Publisher())
    monkeypatch.setattr(handlers, "sleep", record_sleep)
    event = PaymentCreatedEvent(payment_id=uuid4())
    message = cast(RabbitMessage, SimpleNamespace(headers=metadata))
    call = handlers.handle_payment_created(event, session=cast(AsyncSession, None), message=message)
    if reject:
        with pytest.raises(RejectMessage) as rejected:
            await call
        assert rejected.value.extra_options["requeue"] is False
    else:
        await call
    assert calls == expected
    expected_delays = [2.0, 4.0, 8.0][metadata.get("payment-infra-retry-v1", 0) :] if calls else []
    assert delays == expected_delays[: max(0, len(calls) - 1)]


@pytest.mark.parametrize(
    ("error", "origin", "expected"),
    [
        (ArgumentError, "other", "infrastructure_error"),
        (ArgumentError, "gateway_call", "gateway_unknown"),
        (ArgumentError, "reconciliation", "reconciliation_unknown"),
        (ArgumentError, "commit_unknown", "commit_unknown"),
        (TimeoutError, "gateway_call", "gateway_unknown"),
        (ValueError, "attempt_guard", "processing_unknown"),
        (TypeError, "other", "processing_unknown"),
        (AckMessage, "other", "processing_unknown"),
        (NackMessage, "other", "processing_unknown"),
        (SkipMessage, "other", "processing_unknown"),
        (RejectMessage, "other", "processing_unknown"),
    ],
)
def test_failure_reason(error, origin, expected):
    from app.broker.handlers import _failure_reason

    assert _failure_reason(error(), origin) == expected


@pytest.mark.parametrize("cancel_at", ["execute", "rollback", "invalidate"])
async def test_cancellation_survives_cleanup_failure(monkeypatch, cancel_at):
    from unittest.mock import AsyncMock

    from app.broker import handlers

    session = AsyncMock(spec=AsyncSession)
    session.execute.side_effect = RuntimeError
    session.rollback.side_effect = RuntimeError
    session.invalidate.side_effect = RuntimeError
    getattr(session, cancel_at).side_effect = asyncio.CancelledError
    publish = AsyncMock()
    monkeypatch.setattr(handlers.publisher, "publish_retry", publish)
    with pytest.raises(asyncio.CancelledError):
        await handlers.handle_payment_created(
            PaymentCreatedEvent(payment_id=uuid4()), session, cast(RabbitMessage, SimpleNamespace(headers={}))
        )
    session.rollback.assert_awaited_once()
    if cancel_at == "rollback":
        session.invalidate.assert_not_awaited()
    else:
        session.invalidate.assert_awaited_once()
    publish.assert_not_awaited()


@pytest.mark.parametrize("consumed", [0, 3])
async def test_double_cleanup_leaves_source_unsettled(monkeypatch, caplog, consumed):
    from unittest.mock import AsyncMock

    from app.broker import handlers
    from app.broker.publisher import INFRA_RETRY_HEADER

    session = AsyncMock(spec=AsyncSession)
    original = RuntimeError("private-original")
    session.execute.side_effect = original
    session.rollback.side_effect = RuntimeError("private-rollback")
    session.invalidate.side_effect = RuntimeError("private-invalidate")
    publish = AsyncMock()
    monkeypatch.setattr(handlers.publisher, "publish_retry", publish)
    message = cast(RabbitMessage, SimpleNamespace(headers={INFRA_RETRY_HEADER: consumed}))
    try:
        with pytest.raises(SkipMessage) as skipped:
            await handlers.handle_payment_created(PaymentCreatedEvent(payment_id=uuid4()), session, message)
    finally:
        session.execute.assert_awaited_once()
        session.rollback.assert_awaited_once()
        session.invalidate.assert_awaited_once()
        publish.assert_not_awaited()
    assert skipped.value.__context__ is original
    assert "cleanup_failed" in caplog.text
    assert "private-" not in caplog.text


async def test_single_cleanup_failure_still_hands_off(monkeypatch):
    from unittest.mock import AsyncMock

    from app.broker import handlers

    session = AsyncMock(spec=AsyncSession)
    session.execute.side_effect = RuntimeError()
    session.rollback.side_effect = RuntimeError()
    publish = AsyncMock()
    monkeypatch.setattr(handlers.publisher, "publish_retry", publish)
    event = PaymentCreatedEvent(payment_id=uuid4())
    await handlers.handle_payment_created(event, session, cast(RabbitMessage, SimpleNamespace(headers={})))
    session.invalidate.assert_awaited_once()
    publish.assert_awaited_once_with(event, count=1, delay=2)


@pytest.mark.parametrize(
    "key,value",
    [
        ("event_id", None),
        ("occurred_at", None),
        ("attempt", True),
        ("attempt", "1"),
        ("attempt", 1.0),
        ("attempt", 2),
        ("payment_id", str(uuid4())),
    ],
)
async def test_invalid_stored_event_never_sent(monkeypatch, key, value):
    from datetime import UTC, datetime
    from unittest.mock import AsyncMock

    from app import outbox_worker as worker
    from app.core.config import OutboxSettings
    from app.db.models import Outbox, OutboxStatus

    event = PaymentCreatedEvent(payment_id=uuid4())
    data = event.model_dump(mode="json")
    if value is None:
        del data[key]
    else:
        data[key] = value
    row = Outbox(payment_id=event.payment_id, payload=data, attempts=0, publication_uncertain=False)
    publish = AsyncMock()
    monkeypatch.setattr(worker._Generation, "broker_factory", publish)
    monkeypatch.setattr(worker, "exponential_delay", lambda *_: pytest.fail("unexpected delay"))
    session = AsyncMock()
    session.scalar.return_value = datetime.now(UTC)
    async with worker.Publisher() as owner:
        await worker._process(session, row, OutboxSettings(max_failures=1), owner)
    publish.assert_not_called()
    assert row.attempts == 1 and row.status == OutboxStatus.QUARANTINED
    assert row.last_error == "invalid_event" and not row.publication_uncertain


@pytest.fixture
def relay_wire(monkeypatch):
    instances: list[SimpleNamespace] = []

    def create(url, *, default_channel, on_close, on_reconnected):
        assert default_channel.publisher_confirms is True and default_channel.on_return_raises is False
        assert all(b.connection.is_closed for b in instances)
        connection = SimpleNamespace(is_closed=False)

        async def close():
            connection.is_closed = True

        broker = SimpleNamespace(
            connection=connection,
            connect=AsyncMock(return_value=connection),
            stop=AsyncMock(side_effect=close),
            publish=AsyncMock(return_value=Basic.Ack(delivery_tag=1)),
            reconnect=on_reconnected[0],
            disconnect=on_close[0],
        )
        instances.append(broker)
        return broker

    factory = Mock(side_effect=create)
    monkeypatch.setattr(relay._Generation, "broker_factory", factory)
    event = PaymentCreatedEvent(payment_id=uuid4())
    row = models.Outbox(
        id=uuid4(),
        payment_id=event.payment_id,
        payload=event.model_dump(mode="json"),
        routing_key="payments.new",
        status=models.OutboxStatus.PENDING,
        attempts=0,
        publication_uncertain=False,
    )
    return factory, instances, row, event


def _returned(row: models.Outbox, **changes: Any) -> DeliveredMessage:
    fields: dict[str, Any] = dict(reply_code=312, exchange="payments", routing_key=row.routing_key)
    mid = changes.pop("message_id", str(row.id))
    fields.update(changes)
    return DeliveredMessage(
        Basic.Return(**fields), ContentHeader(properties=Basic.Properties(message_id=mid)), b"sensitive-body", Mock()
    )


@pytest.mark.parametrize(
    "case",
    [
        "none",
        "true",
        "false",
        "async",
        "mock_spec",
        "async_spec",
        "truthy",
        "nack",
        "other",
        "bad_tag",
        "wrong_id",
        "missing_id",
        "exchange",
        "key",
        "code",
        "stale",
        "opaque_error",
        "ack",
        "return",
    ],
)
async def test_relay_raw_outcomes(relay_wire, case, caplog):
    factory, instances, row, _event = relay_wire
    results = {
        "none": None,
        "true": True,
        "false": False,
        "async": AsyncMock(),
        "mock_spec": Mock(spec=Basic.Ack),
        "async_spec": AsyncMock(spec=Basic.Ack),
        "truthy": object(),
        "nack": Basic.Nack(delivery_tag=1),
        "other": Basic.Reject(delivery_tag=1),
        "bad_tag": Basic.Ack(delivery_tag=0),
        "wrong_id": _returned(row, message_id=str(uuid4())),
        "missing_id": _returned(row, message_id=None),
        "exchange": _returned(row, exchange="sensitive-exchange"),
        "key": _returned(row, routing_key="sensitive-key"),
        "code": _returned(row, reply_code=313),
        "return": _returned(row),
    }
    create = factory.side_effect

    def inject(*args, **kwargs):
        b = create(*args, **kwargs)

        async def publish(*args, **kwargs):
            assert kwargs["message_id"] == str(row.id) and kwargs["mandatory"] and kwargs["persist"]
            if case == "stale":
                b.reconnect(b.connection)
            if case == "opaque_error":
                raise ValueError("sensitive-error")
            return results.get(case, Basic.Ack(delivery_tag=1))

        b.publish.side_effect = publish
        return b

    factory.side_effect = inject
    async with asyncio.timeout(5), relay.Publisher() as owner:
        await relay._process(AsyncMock(), row, OutboxSettings(_env_file=None), owner)
        (b,) = instances
        b.publish.assert_awaited_once()
        if case == "ack":
            assert row.status == models.OutboxStatus.PUBLISHED and row.attempts == 0 and row.published_at
        else:
            assert row.status == models.OutboxStatus.PENDING and row.attempts == 1 and not row.published_at
            assert row.last_error == ("publish_failed" if case == "return" else "publish_unknown")
        ambiguous = case not in ("ack", "return")
        assert b.connection.is_closed == ambiguous and row.publication_uncertain == ambiguous
    assert b.connection.is_closed and "sensitive-" not in caplog.text
    if case in ("return", "none"):
        observed = next(json.loads(r.message) for r in caplog.records if r.message.startswith("{"))
        assert observed["category"] == ("no_route" if case == "return" else "unexpected_result")
        assert observed["stage"] == "publication" and observed["reason"] == row.last_error


async def test_relay_generation_isolation(relay_wire):
    _factory, instances, row, event = relay_wire
    async with asyncio.timeout(5), relay.Publisher() as owner:
        for i in range(5):
            assert await owner.publish(row, event) == "confirmed"
            assert len(instances) == i + 1
            if i:
                old = instances[i - 1]
                old.disconnect(old.connection, None)
                old.reconnect(old.connection)
            current = instances[i]
            current.publish.return_value = None
            assert await owner.publish(row, event) == "publish_unknown"
            assert current.connection.is_closed and current.publish.await_count == 2
    assert all(b.stop.await_count == 1 for b in instances)


async def test_relay_startup_cancellation(relay_wire):
    factory, instances, row, event = relay_wire
    entered = asyncio.Event()
    create = factory.side_effect

    def inject(*args, **kwargs):
        b = create(*args, **kwargs)

        async def connect():
            entered.set()
            await asyncio.Future()

        b.connect.side_effect = connect
        return b

    factory.side_effect = inject

    async def start() -> None:
        async with relay.Publisher() as owner:
            await owner.publish(row, event)

    async with asyncio.timeout(5):
        task = asyncio.create_task(start())
        await entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    (b,) = instances
    b.stop.assert_awaited_once()
    b.publish.assert_not_awaited()


async def test_relay_configuration_rejected_before_selection(monkeypatch):
    factory = Mock()
    monkeypatch.setattr(relay, "SessionFactory", factory)
    monkeypatch.setattr(
        relay, "Channel", lambda **kwargs: SimpleNamespace(publisher_confirms=False, on_return_raises=False)
    )
    with pytest.raises(relay.CleanupError):
        await relay.publish_batch()
    factory.assert_not_called()


def test_relay_import_failure_sanitized():
    proc = subprocess.run(
        [sys.executable, "-m", "app.outbox_worker"],
        env={**os.environ, "POSTGRES_PORT": "sentinel-invalid-port", "POSTGRES_ECHO": "true"},
        timeout=15,
        capture_output=True,
        text=True,
    )
    logs = proc.stdout + proc.stderr
    assert proc.returncode != 0 and "outbox_fatal" in logs
    assert "sentinel-" not in logs and "Traceback" not in logs


async def test_relay_requires_public_api_before_selection(monkeypatch):
    async def incompatible(self, event):
        raise AssertionError

    selection = Mock(side_effect=AssertionError("unexpected selection"))
    monkeypatch.setattr(relay, "SessionFactory", selection)
    monkeypatch.setattr(RabbitBroker, "publish", incompatible)
    with pytest.raises(relay.CleanupError):
        await relay.publish_batch()
    selection.assert_not_called()


async def test_relay_batch_reentry(monkeypatch):
    from unittest.mock import MagicMock

    from app.repositories.outbox import OutboxRepository

    session = MagicMock()
    session.__aenter__.return_value = session
    factory = MagicMock(return_value=session)
    monkeypatch.setattr(relay, "SessionFactory", factory)
    async with relay.Publisher() as owner:

        async def nested(*args):
            if factory.call_count > 1:
                pytest.fail("re-entered during selection")
            with pytest.raises(relay.CleanupError):
                await relay.publish_batch(owner)
            return []

        monkeypatch.setattr(OutboxRepository, "lock_pending", nested)
        assert await relay.publish_batch(owner) == 0
        factory.assert_called_once()


def test_relay_dependency_and_echo_sanitized():
    script = """
import logging
import asyncio
from unittest.mock import AsyncMock, Mock
from app import outbox_worker as relay
from sqlalchemy import create_engine, text
relay._configure_logging()
logging.getLogger('aiormq.channel').error('unmatched %r', b'sentinel-body')
logging.getLogger('aio_pika.robust_connection').error('sentinel-reconnect')
with create_engine('sqlite://',echo=True).connect() as conn:
    conn.execute(text('select :v'),{'v':'sentinel-value'})
async def fail():
    loop = asyncio.get_running_loop()
    loop.call_exception_handler(dict(message="sentinel-task", exception=RuntimeError("sentinel-error"),
                                     task=asyncio.current_task()))
    print("task handler called")
    broker = Mock(connect=AsyncMock(return_value=Mock()),
                  publish=AsyncMock(side_effect=RuntimeError('sentinel-publish')),
                  stop=AsyncMock(side_effect=RuntimeError('sentinel-stop')))
    broker.connect.return_value.close=AsyncMock(side_effect=RuntimeError('sentinel-close'))
    relay._Generation.broker_factory=Mock(return_value=broker)
    async with relay.Publisher() as owner:
        await owner.publish(Mock(id='test',routing_key='payments.new'),Mock())
asyncio.run(fail())
"""
    proc = subprocess.run([sys.executable, "-c", script], timeout=15, capture_output=True, text=True)
    assert proc.returncode != 0
    output = proc.stdout + proc.stderr
    assert "task handler called" in output and "outbox_dependency_diagnostic" in output
    assert all(category in output for category in ("unknown", "retiring", "cleanup_failed", "outbox_fatal"))
    assert "sentinel-" not in output and "Traceback" not in output
