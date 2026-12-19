import asyncio
from decimal import Decimal
from types import SimpleNamespace
from typing import cast
from uuid import uuid4

import pytest
import pytest_asyncio
from faststream.exceptions import AckMessage, NackMessage, RejectMessage, SkipMessage
from faststream.rabbit import RabbitMessage
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError
from sqlalchemy.exc import ArgumentError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.retry import exponential_delay
from app.db import models  # noqa: F401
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
    monkeypatch.setattr("app.outbox_worker.broker.publish", publish)
    monkeypatch.setattr(worker, "exponential_delay", lambda *_: pytest.fail("unexpected delay"))
    session = AsyncMock()
    session.scalar.return_value = datetime.now(UTC)
    await worker._process(session, row, OutboxSettings(max_failures=1))
    publish.assert_not_awaited()
    assert row.attempts == 1 and row.status == OutboxStatus.QUARANTINED
    assert row.last_error == "invalid_event" and not row.publication_uncertain
