from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from sqlalchemy import func, or_, select, text, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from app.broker.topology import PAYMENTS_NEW_RK
from app.db.models import Outbox, OutboxRedrive, OutboxStatus, Payment, PaymentStatus
from app.schemas.events import PaymentCreatedEvent


def stored_event(row: Outbox) -> PaymentCreatedEvent:
    # Never let Pydantic recreate missing identity or coerce a logical attempt.
    data = row.payload
    if (
        not isinstance(data, dict)
        or type(data.get("attempt")) is not int
        or data["attempt"] != 1
        or not all(isinstance(data.get(key), str) for key in ("event_id", "payment_id", "occurred_at"))
    ):
        raise ValueError("invalid_event")
    event = PaymentCreatedEvent.model_validate(data)
    if event.payment_id != row.payment_id or event.occurred_at.tzinfo is None:
        raise ValueError("invalid_event")
    return event


def quarantine_fields(row: Outbox) -> dict[str, object]:
    assert row.quarantined_at is not None
    return dict(
        outbox_id=str(row.id),
        quarantine_reason=row.quarantine_reason,
        attempts=row.attempts,
        quarantined_at=row.quarantined_at.isoformat(),
        redrive_generation=row.redrive_generation,
        publication_uncertain=row.publication_uncertain,
    )


class RedriveRefused(Exception):
    pass


@dataclass(frozen=True)
class RedriveRequest:
    request_id: UUID
    outbox_id: UUID
    generation: int
    reason: str


class OutboxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def add(self, event: Outbox) -> None:
        self._session.add(event)

    async def lock_pending(self, limit: int, max_failures: int) -> Sequence[Outbox]:
        stmt = (
            select(Outbox)
            .where(
                Outbox.status == OutboxStatus.PENDING,
                or_(Outbox.attempts >= max_failures, Outbox.available_at <= func.now()),
            )
            .order_by(Outbox.created_at, Outbox.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return (await self._session.scalars(stmt)).all()

    async def quarantine_count(self) -> int:
        return (
            await self._session.scalar(
                select(func.count()).select_from(Outbox).where(Outbox.status == OutboxStatus.QUARANTINED)
            )
        ) or 0

    async def quarantined(self, limit: int, after: tuple[datetime, UUID] | None) -> Sequence[Outbox]:
        stmt = select(Outbox).where(Outbox.status == OutboxStatus.QUARANTINED)
        if after is not None:
            stmt = stmt.where(tuple_(Outbox.quarantined_at, Outbox.id) > after)
        return (await self._session.scalars(stmt.order_by(Outbox.quarantined_at, Outbox.id).limit(limit))).all()

    async def receipt(self, request: RedriveRequest) -> OutboxRedrive | None:
        entry = await self._session.get(OutboxRedrive, request.request_id)
        if entry and (entry.outbox_id, entry.generation, entry.reason) != (
            request.outbox_id,
            request.generation,
            request.reason,
        ):
            raise RedriveRefused("request_conflict")
        return entry

    async def redrive(self, request: RedriveRequest) -> OutboxRedrive:
        """Caller owns the transaction. Always lock the parent before the child."""
        session = self._session
        await session.execute(text("SET LOCAL lock_timeout = '5s'"))
        if existing := await self.receipt(request):
            return existing
        pid = await session.scalar(select(Outbox.payment_id).where(Outbox.id == request.outbox_id))
        payment = await session.get(Payment, pid, with_for_update=True, populate_existing=True) if pid else None
        row = await session.get(Outbox, request.outbox_id, with_for_update=True, populate_existing=True)
        # A concurrent command may have committed while we waited.
        if existing := await self.receipt(request):
            return existing
        if not row or not payment or row.payment_id != payment.id:
            raise RedriveRefused("missing_event")
        if (
            row.status != OutboxStatus.QUARANTINED
            or row.redrive_generation != request.generation
            or row.redrive_generation >= 2**63 - 1
        ):
            raise RedriveRefused("ineligible_generation")
        if payment.status != PaymentStatus.PENDING or payment.attempts != 0:
            raise RedriveRefused("ineligible_payment")
        if row.publication_uncertain and request.reason != "manual_reconciliation":
            raise RedriveRefused("reconciliation_required")
        if row.event_type != "payment.created" or row.routing_key != PAYMENTS_NEW_RK:
            raise RedriveRefused("invalid_route")
        try:
            event = stored_event(row)
        except ValueError:
            raise RedriveRefused("invalid_event") from None
        audit = OutboxRedrive(
            request_id=request.request_id,
            outbox_id=row.id,
            generation=row.redrive_generation,
            event_id=event.event_id,
            failure_count=row.attempts,
            quarantined_at=row.quarantined_at,
            quarantine_reason=row.quarantine_reason,
            last_failure_code=row.last_error,
            publication_uncertain=row.publication_uncertain,
            reason=request.reason,
        )
        session.add(audit)
        row.attempts = 0
        row.redrive_generation += 1
        row.status = OutboxStatus.PENDING
        row.available_at = func.clock_timestamp()
        row.quarantined_at = row.quarantine_reason = row.last_error = None
        await session.flush()
        return audit
