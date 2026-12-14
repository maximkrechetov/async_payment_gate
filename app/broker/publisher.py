import asyncio
import logging
from datetime import timedelta

from aio_pika import DeliveryMode, Message, connect
from aio_pika.abc import AbstractConnection, AbstractExchange
from aio_pika.exceptions import PublishError
from pamqp.commands import Basic

from app.broker.topology import RETRY_EXCHANGE, RETRY_RK
from app.schemas.events import PaymentCreatedEvent

INFRA_RETRY_HEADER = "payment-infra-retry-v1"
INFRA_RETRY_DELAYS = (2, 4, 8)
PUBLISH_TIMEOUT = 5.0
PUBLISH_LOCK_TIMEOUT = 5.0
CLOSE_TIMEOUT = 2.0

logger = logging.getLogger(__name__)


class RetryPublicationError(Exception): ...


class PaymentEventPublisher:
    def __init__(self, url: str) -> None:
        self._url = url
        self._lock = asyncio.Lock()
        self._connection: AbstractConnection | None = None
        self._exchange: AbstractExchange | None = None

    async def _get_exchange(self) -> AbstractExchange:
        if self._connection is None or self._connection.is_closed:
            self._exchange = None
            self._connection = await connect(self._url, timeout=PUBLISH_TIMEOUT)
        if self._exchange is None:
            channel = await self._connection.channel(publisher_confirms=True, on_return_raises=True)
            self._exchange = await channel.get_exchange(RETRY_EXCHANGE.name, ensure=False)
        return self._exchange

    async def _retire(self) -> None:
        connection, self._connection = self._connection, None
        self._exchange = None
        if connection is not None and not connection.is_closed:
            try:
                async with asyncio.timeout(CLOSE_TIMEOUT):
                    await connection.close()
            except Exception as exc:
                logger.warning("Retry connection close failed (%s)", type(exc).__name__)

    async def aclose(self) -> None:
        async with self._lock:
            await self._retire()

    async def publish_retry(self, event: PaymentCreatedEvent, *, count: int, delay: float) -> None:
        try:
            async with asyncio.timeout(PUBLISH_LOCK_TIMEOUT):
                await self._lock.acquire()
        except TimeoutError as exc:
            raise RetryPublicationError("Retry publisher is busy") from exc

        try:
            async with asyncio.timeout(PUBLISH_TIMEOUT):
                exchange = await self._get_exchange()
                confirmation = await exchange.publish(
                    Message(
                        event.model_dump_json().encode(),
                        content_type="application/json",
                        headers={INFRA_RETRY_HEADER: count},
                        delivery_mode=DeliveryMode.PERSISTENT,
                        expiration=timedelta(seconds=delay),
                        message_id=str(event.event_id),
                    ),
                    routing_key=RETRY_RK,
                    mandatory=True,
                )
                if not isinstance(confirmation, Basic.Ack):
                    raise RetryPublicationError("Retry publish had no positive confirmation")
        except PublishError as exc:
            raise RetryPublicationError("Retry publication was returned") from exc
        except asyncio.CancelledError:
            await self._retire()
            raise
        except Exception as exc:
            # Late results must remain on the old connection, even if the same
            # event message ID is reused on the replacement channel.
            await self._retire()
            raise RetryPublicationError("Retry publication was not confirmed") from exc
        finally:
            self._lock.release()
