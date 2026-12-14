import asyncio
import logging
from datetime import UTC, datetime

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import GatewayUnavailable
from app.db.models import Payment, PaymentStatus, WebhookStatus
from app.schemas.events import PaymentCreatedEvent
from app.services.gateway import PaymentGatewayEmulator
from app.services.webhook import WebhookNotifier

logger = logging.getLogger(__name__)

GATEWAY_TIMEOUT = 10.0
LOCK_TIMEOUT = "12s"


class InvalidPaymentAttempt(ValueError):
    pass


class PaymentProcessor:
    def __init__(
        self,
        session: AsyncSession,
        gateway: PaymentGatewayEmulator,
        notifier: WebhookNotifier,
    ) -> None:
        self._session = session
        self._gateway = gateway
        self._notifier = notifier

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

        try:
            delivery = await self._notifier.send(payment)
            payment.webhook_status = WebhookStatus.DELIVERED if delivery.delivered else WebhookStatus.FAILED
            payment.webhook_attempts = delivery.attempts
            payment.webhook_error = delivery.error
            payment.webhook_delivered_at = delivery.delivered_at
            await self._session.commit()
        except Exception:
            logger.error("Webhook processing failed after terminal commit for payment %s", event.payment_id)
            # A failed rollback here must not route a terminal payment to a payment retry.
            try:
                await self._session.rollback()
            except Exception:
                logger.error("Webhook transaction cleanup failed for payment %s", event.payment_id)
        return False
