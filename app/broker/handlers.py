import logging
from asyncio import sleep
from collections.abc import Mapping
from typing import Annotated

from faststream import AckPolicy, Depends
from faststream.exceptions import RejectMessage, SkipMessage
from faststream.rabbit import Channel, RabbitMessage, RabbitRouter
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.broker.publisher import (
    INFRA_RETRY_DELAYS,
    INFRA_RETRY_HEADER,
    PaymentEventPublisher,
    RetryPublicationError,
)
from app.broker.topology import PAYMENTS_EXCHANGE, PAYMENTS_NEW_QUEUE
from app.core.config import settings
from app.core.exceptions import GatewayUnavailable
from app.core.retry import exponential_delay
from app.db.session import get_consumer_session
from app.schemas.events import PaymentCreatedEvent
from app.services.gateway import get_gateway
from app.services.processing import FailureOrigin, InvalidPaymentAttempt, PaymentProcessor

logger = logging.getLogger(__name__)
router = RabbitRouter()
publisher = PaymentEventPublisher(settings.rabbitmq.url)


def _failure_reason(exc: Exception, origin: FailureOrigin) -> str:
    if origin == "attempt_guard" and isinstance(exc, InvalidPaymentAttempt):
        return "invalid_attempt"
    if origin == "committed_gateway_retry" and isinstance(exc, GatewayUnavailable):
        return "gateway_retry"
    if origin == "gateway_call":
        return "gateway_unknown"
    if origin == "reconciliation":
        return "reconciliation_unknown"
    if origin == "commit_unknown":
        return "commit_unknown"
    if isinstance(exc, (SQLAlchemyError, OSError)):
        return "infrastructure_error"
    return "processing_unknown"


def _read_infra_count(headers: Mapping[str, object]) -> int:
    if any(key.startswith("payment-infra-retry-v") and key != INFRA_RETRY_HEADER for key in headers):
        raise ValueError("Unsupported infrastructure retry header version")
    count = headers.get(INFRA_RETRY_HEADER, 0)
    if type(count) is not int or not 0 <= count <= len(INFRA_RETRY_DELAYS):
        raise ValueError("Invalid infrastructure retry counter")
    return count


async def _retry_with_fallback(event: PaymentCreatedEvent, count: int, *, gateway_retry: bool) -> None:
    if not gateway_retry and count == len(INFRA_RETRY_DELAYS):
        logger.error("Payment %s: infrastructure retry budget exhausted (attempt=%d)", event.payment_id, event.attempt)
        raise RejectMessage(requeue=False)

    retry = event
    gateway_delay = 0.0
    if gateway_retry:
        retry = event.model_copy(update={"attempt": event.attempt + 1})
        gateway_delay = exponential_delay(event.attempt, settings.retry.base_delay)
    publication_count = 0 if gateway_retry else count + 1
    initial_delay = gateway_delay if gateway_retry else INFRA_RETRY_DELAYS[count]
    try:
        await publisher.publish_retry(retry, count=publication_count, delay=initial_delay)
        return
    except RetryPublicationError:
        logger.warning("Payment %s: retry routing failed or uncertain (attempt=%d)", event.payment_id, event.attempt)

    for slot in range(count, len(INFRA_RETRY_DELAYS)):
        await sleep(INFRA_RETRY_DELAYS[slot])
        try:
            await publisher.publish_retry(
                retry,
                count=0 if gateway_retry else slot + 1,
                delay=gateway_delay,
            )
            return
        except RetryPublicationError:
            logger.warning(
                "Payment %s: retry publication fallback failed (attempt=%d, slot=%d)",
                event.payment_id,
                event.attempt,
                slot + 1,
            )

    logger.error("Payment %s: retry publication fallback exhausted (attempt=%d)", event.payment_id, event.attempt)
    raise RejectMessage(requeue=False)


@router.subscriber(
    PAYMENTS_NEW_QUEUE,
    exchange=PAYMENTS_EXCHANGE,
    channel=Channel(prefetch_count=5),
    ack_policy=AckPolicy.REJECT_ON_ERROR,
)
async def handle_payment_created(
    event: PaymentCreatedEvent,
    session: Annotated[AsyncSession, Depends(get_consumer_session)],
    message: RabbitMessage,
) -> None:
    try:
        count = _read_infra_count(message.headers)
    except ValueError as exc:
        logger.warning("Payment %s: %s", event.payment_id, exc)
        raise RejectMessage(requeue=False) from exc

    processor = PaymentProcessor(session, get_gateway())
    try:
        terminal_gateway_failure = await processor.handle(event)
    except Exception as exc:
        if processor.cleanup_failed:
            logger.critical(
                "Payment %s: cleanup_failed (origin=%s, attempt=%d, infra=%d), delivery unsettled",
                event.payment_id,
                processor.failure_origin,
                event.attempt,
                count,
            )
            raise SkipMessage() from None
        reason = _failure_reason(exc, processor.failure_origin)
        log = logger.error if reason.endswith("_unknown") else logger.warning
        log("Payment %s: %s (attempt=%d, infra=%d)", event.payment_id, reason, event.attempt, count)
        if reason == "invalid_attempt":
            raise RejectMessage(requeue=False) from None
        await _retry_with_fallback(event, count, gateway_retry=reason == "gateway_retry")
    else:
        if not terminal_gateway_failure:
            return
        logger.error("Payment %s: final gateway attempt failed (attempt=%d)", event.payment_id, event.attempt)
        raise RejectMessage(requeue=False)
