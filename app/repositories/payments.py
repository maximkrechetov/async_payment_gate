from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Payment


class PaymentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, payment_id: UUID) -> Payment | None:
        return await self._session.get(Payment, payment_id)

    async def get_for_replay(self, key: str, metadata: dict[str, Any]) -> tuple[Payment, bool] | None:
        # JSONB equality distinguishes JSON booleans from numbers, unlike Python dict equality.
        result = await self._session.execute(
            select(Payment, Payment.meta == metadata).where(Payment.idempotency_key == key)
        )
        return result.tuples().one_or_none()

    def add(self, payment: Payment) -> None:
        self._session.add(payment)
