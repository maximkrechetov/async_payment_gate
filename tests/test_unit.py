from decimal import Decimal
from types import SimpleNamespace
from typing import cast
from uuid import uuid4

import pytest
import pytest_asyncio
from faststream.exceptions import RejectMessage
from faststream.rabbit import RabbitMessage
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError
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
        async def handle(self, event):
            if outcome == "invalid_header":
                pytest.fail("Invalid retry metadata reached the payment processor")
            if outcome == "database":
                raise TimeoutError
            if outcome == "gateway":
                raise GatewayUnavailable("gateway unavailable")
            if outcome == "bad_attempt":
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
