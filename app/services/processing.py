import asyncio
from datetime import UTC, datetime

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import GatewayUnavailable
from app.db.models import Payment, PaymentStatus
from app.repositories.webhook_deliveries import enqueue_delivery
from app.schemas.events import PaymentCreatedEvent
from app.services.gateway import PaymentGatewayEmulator

GATEWAY_TIMEOUT = 10.0
LOCK_TIMEOUT = "12s"


class InvalidPaymentAttempt(ValueError):
    pass


class PaymentProcessor:
    def __init__(
        self,
        session: AsyncSession,
        gateway: PaymentGatewayEmulator,
    ) -> None:
        self._session = session
        self._gateway = gateway

    async def handle(self, event: PaymentCreatedEvent) -> bool:
        """Return whether an exhausted gateway failure was durably finalized."""
        gateway_failure = None
        try:
            await self._session.execute(
                text("SELECT set_config('lock_timeout', :timeout, true)"), {"timeout": LOCK_TIMEOUT}
            )
            payment = await self._session.get(Payment, event.payment_id, populate_existing=True, with_for_update=True)
            if not 1 <= event.attempt <= settings.retry.max_attempts:
                raise InvalidPaymentAttempt("attempt outside the configured range")
            if payment is None or payment.status is not PaymentStatus.PENDING or event.attempt < payment.attempts:
                await self._session.rollback()
                return False
            if event.attempt > payment.attempts + 1:
                raise InvalidPaymentAttempt("attempt skips the next logical number")

            payment.attempts = event.attempt
            try:
                async with asyncio.timeout(GATEWAY_TIMEOUT):
                    result = await self._gateway.charge(payment)
            except GatewayUnavailable as exc:
                gateway_failure = exc
                if event.attempt == settings.retry.max_attempts:
                    payment.status = PaymentStatus.FAILED
                    payment.error = f"Processing failed after {event.attempt} attempts: {exc}"
                    payment.processed_at = datetime.now(UTC)
            else:
                payment.status = PaymentStatus.SUCCEEDED if result.succeeded else PaymentStatus.FAILED
                payment.error = None if result.succeeded else result.detail
                payment.processed_at = datetime.now(UTC)
                webhook = settings.webhook
                webhook.validate_retry_policy()
                enqueue_delivery(self._session, payment.id, webhook.max_attempts, webhook.base_delay)
            try:
                await self._session.commit()
            except (SQLAlchemyError, OSError):
                await self._session.rollback()
                await self._session.execute(
                    text("SELECT set_config('lock_timeout', :timeout, true)"), {"timeout": LOCK_TIMEOUT}
                )
                current = await self._session.get(
                    Payment, event.payment_id, populate_existing=True, with_for_update=True
                )
                already_resolved = current is None or (
                    current.status is not PaymentStatus.PENDING or current.attempts > event.attempt
                )
                if already_resolved:
                    await self._session.rollback()
                    return False
                raise
        except BaseException:
            try:
                await self._session.rollback()
            except Exception:
                await self._session.invalidate()
            raise

        if gateway_failure is not None:
            if event.attempt == settings.retry.max_attempts:
                return True
            raise gateway_failure

        return False
