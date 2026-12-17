from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import DateTime, func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import webhook_retry_delay
from app.db.models import Payment, WebhookDelivery, WebhookDeliveryState, WebhookOutcome, WebhookStatus
from app.schemas.events import PaymentWebhookPayload


@dataclass(frozen=True, slots=True)
class Reservation:
    payment_id: UUID
    token: UUID
    attempt: int


@dataclass(frozen=True, slots=True)
class WebhookRequest:
    url: str
    payload: PaymentWebhookPayload


def enqueue_delivery(session: AsyncSession, payment_id: UUID, max_attempts: int, base_delay_seconds: float) -> None:
    session.add(
        WebhookDelivery(
            payment_id=payment_id,
            max_attempts=max_attempts,
            base_delay_seconds=base_delay_seconds,
        )
    )


async def _database_time(session: AsyncSession) -> datetime:
    now = await session.scalar(select(func.clock_timestamp(type_=DateTime(timezone=True))))
    assert isinstance(now, datetime)
    return now


async def _record_outcome(
    session: AsyncSession,
    job: WebhookDelivery,
    outcome: WebhookOutcome,
    error: str | None,
    timestamp: datetime,
) -> None:
    job.last_outcome = outcome
    job.owner_token = None
    if outcome is WebhookOutcome.SUCCESS:
        job.state = WebhookDeliveryState.DELIVERED
        job.available_at = None
        job.finished_at = timestamp
        status = WebhookStatus.DELIVERED
        delivered_at = timestamp
    elif job.reserved_attempts == job.max_attempts or outcome in (
        WebhookOutcome.POLICY_REJECTED,
        WebhookOutcome.RESOLUTION_FAILED,
    ):
        job.state = WebhookDeliveryState.FAILED
        job.available_at = None
        job.finished_at = timestamp
        status = WebhookStatus.FAILED
        delivered_at = None
    else:
        job.state = WebhookDeliveryState.PENDING
        job.available_at = timestamp + timedelta(
            seconds=webhook_retry_delay(job.base_delay_seconds, job.reserved_attempts)
        )
        status = WebhookStatus.PENDING
        delivered_at = None

    await session.execute(
        update(Payment)
        .where(Payment.id == job.payment_id)
        .values(
            webhook_status=status,
            webhook_attempts=job.reserved_attempts,
            webhook_error=error,
            webhook_delivered_at=delivered_at,
        )
    )


async def claim_due(session: AsyncSession, token: UUID, lease_seconds: float) -> Reservation | None:
    # Keep the fixed partial-index predicate visible to PostgreSQL's planner.
    job = await session.scalar(
        select(WebhookDelivery)
        .where(
            text("state IN ('pending','in_flight')"),
            WebhookDelivery.available_at <= func.statement_timestamp(),
        )
        .order_by(WebhookDelivery.available_at, WebhookDelivery.payment_id)
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    if job is None:
        return None

    now = await _database_time(session)
    if job.state == WebhookDeliveryState.IN_FLIGHT:
        assert job.available_at is not None
        # A recovered job may wait through a backoff measured from its old lease.
        timestamp = now if job.reserved_attempts == job.max_attempts else job.available_at
        await _record_outcome(session, job, WebhookOutcome.UNKNOWN, "delivery_lease_expired", timestamp)
        return None

    job.state = WebhookDeliveryState.IN_FLIGHT
    job.owner_token = token
    job.reserved_attempts += 1
    job.available_at = now + timedelta(seconds=lease_seconds)
    await session.execute(
        update(Payment).where(Payment.id == job.payment_id).values(webhook_attempts=job.reserved_attempts)
    )
    return Reservation(job.payment_id, token, job.reserved_attempts)


async def dispatch_payload(
    session: AsyncSession, reservation: Reservation, required_seconds: float
) -> WebhookRequest | None:
    payment = await session.scalar(
        select(Payment)
        .join(WebhookDelivery, WebhookDelivery.payment_id == Payment.id)
        .where(
            WebhookDelivery.payment_id == reservation.payment_id,
            WebhookDelivery.state == WebhookDeliveryState.IN_FLIGHT,
            WebhookDelivery.owner_token == reservation.token,
            WebhookDelivery.available_at > func.clock_timestamp() + timedelta(seconds=required_seconds),
        )
    )
    if payment is None:
        return None
    return WebhookRequest(
        url=payment.webhook_url,
        payload=PaymentWebhookPayload(
            payment_id=payment.id,
            status=payment.status,
            amount=payment.amount,
            currency=payment.currency,
            idempotency_key=payment.idempotency_key,
            processed_at=payment.processed_at,
        ),
    )


async def complete_delivery(
    session: AsyncSession,
    reservation: Reservation,
    outcome: WebhookOutcome,
    error: str | None = None,
) -> bool:
    job = await session.get(WebhookDelivery, reservation.payment_id, populate_existing=True, with_for_update=True)
    if job is None or job.state != WebhookDeliveryState.IN_FLIGHT or job.owner_token != reservation.token:
        return False

    now = await _database_time(session)
    if job.available_at is None or job.available_at <= now:
        return False

    await _record_outcome(session, job, outcome, error, now)
    return True
