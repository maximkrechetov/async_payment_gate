import asyncio
import inspect
import json
import logging
import signal
import sys
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from datetime import UTC, datetime, timedelta
from types import TracebackType
from typing import Any, Literal, Self

from aio_pika import RobustConnection
from aiormq.abc import DeliveredMessage
from aiormq.exceptions import DeliveryError
from faststream.rabbit import Channel, RabbitBroker
from pamqp.commands import Basic
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession


def _configure_logging() -> None:
    """Only the relay executable owns the process-wide logging boundary."""
    factory = logging.getLogRecordFactory()

    def safe_record(*args: Any, **kwargs: Any) -> logging.LogRecord:
        record = factory(*args, **kwargs)
        # Dependency handlers (including SQL echo) may bypass root filters.
        if record.name != __name__:
            record.msg = "outbox_dependency_diagnostic"
            record.args = ()
            record.exc_info = record.exc_text = record.stack_info = None
        return record

    logging.setLogRecordFactory(safe_record)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s", force=True)
    sys.excepthook = lambda *_: logging.getLogger(__name__).critical("outbox_fatal")


if __name__ == "__main__":
    # Settings and engine construction can fail before asyncio.run.
    _configure_logging()

from app.broker.topology import PAYMENTS_EXCHANGE, ensure_topology  # noqa: E402
from app.core.config import OutboxSettings, settings  # noqa: E402
from app.core.retry import exponential_delay  # noqa: E402
from app.db.models import Outbox, OutboxStatus  # noqa: E402
from app.db.session import SessionFactory, engine  # noqa: E402
from app.repositories.outbox import OutboxRepository, quarantine_fields, stored_event  # noqa: E402
from app.schemas.events import PaymentCreatedEvent  # noqa: E402

logger = logging.getLogger(__name__)

Outcome = Literal["confirmed", "publish_failed", "publish_unknown"]


class CleanupError(RuntimeError):
    """The relay must terminate without trying another generation."""


def _observe(category: str, generation: int, row: Outbox | None = None) -> None:
    fields = {
        "event": "outbox_observation",
        "stage": "publication" if row is not None else "lifecycle",
        "category": category,
        "publisher_generation": generation,
    }
    if row is not None:
        fields["outbox_id"] = str(row.id)
        fields["reason"] = "publish_failed" if category in ("pre_send_failure", "no_route") else "publish_unknown"
    logger.warning("%s", json.dumps(fields))


def _classify(raw: object, row: Outbox) -> str:
    # Exact types matter. In particular, truthy objects are not confirmations.
    if type(raw) is Basic.Ack:
        if type(raw.delivery_tag) is int and 0 < raw.delivery_tag < 2**64 and type(raw.multiple) is bool:
            return "ack"
    elif type(raw) is Basic.Nack:
        return "nack"
    elif type(raw) is DeliveredMessage:
        frame = raw.delivery
        if (
            type(frame) is Basic.Return
            and type(frame.reply_code) is int
            and frame.reply_code == 312
            and type(raw.header.properties.message_id) is str
            and raw.header.properties.message_id == str(row.id)
            and type(frame.exchange) is str
            and frame.exchange == PAYMENTS_EXCHANGE.name
            and type(frame.routing_key) is str
            and frame.routing_key == row.routing_key
        ):
            return "no_route"
        return "correlation_mismatch"
    return "unexpected_result"


def _check_api() -> None:
    # Fail before selection if an incompatible client cannot enforce the contract.
    try:
        inspect.signature(RabbitBroker).bind("", default_channel=None, on_close=[], on_reconnected=[])
        inspect.signature(RabbitBroker.publish).bind(
            None, None, exchange=None, routing_key="", mandatory=True, persist=True, message_id=""
        )
        for operation in (RabbitBroker.connect, RabbitBroker.stop, RobustConnection.close):
            inspect.signature(operation).bind(None)
    except (AttributeError, TypeError, ValueError):
        raise CleanupError("Confirmed publisher API unavailable") from None


class _Generation:
    broker_factory = RabbitBroker

    def __init__(self, number: int, channel: Channel) -> None:
        self.number = number
        self.valid = True
        self.connection: RobustConnection | None = None
        self.broker = type(self).broker_factory(
            settings.rabbitmq.url,
            default_channel=channel,
            on_close=[self.closed],
            on_reconnected=[self.reconnected],
        )

    def closed(self, *_: object) -> None:
        self.valid = False

    def reconnected(self, *_: object) -> None:
        self.valid = False
        _observe("reconnected", self.number)

    async def close(self) -> None:
        try:
            await self.broker.stop()
            if self.connection is None or self.connection.is_closed is not True:
                raise CleanupError
        except BaseException:
            # A second successful close cannot prove that the first released its transport.
            _observe("cleanup_failed", self.number)
            if self.connection is not None:
                with suppress(Exception, asyncio.CancelledError):
                    await self.connection.close()
            raise CleanupError("Publisher closure unverified") from None
        _observe("closed", self.number)


class Publisher:
    """One sequential task owns the broker and all its cleanup, across batches."""

    def __init__(self) -> None:
        _check_api()
        self.channel = Channel(publisher_confirms=True, on_return_raises=False)
        self._task: asyncio.Task[Any] | None = None
        self._generation: _Generation | None = None
        self._cleanup: asyncio.Task[None] | None = None
        self._number = 0
        self._stopped = False
        self._sending = False
        self._in_batch = False
        self.check_configuration()

    def check_configuration(self) -> None:
        if self.channel.publisher_confirms is not True or self.channel.on_return_raises is not False:
            raise CleanupError("Confirmed publisher configuration required")

    def check_owner(self) -> None:
        if self._stopped or self._task is not asyncio.current_task() or self._sending or self._cleanup is not None:
            raise CleanupError("Publisher is unavailable")
        self.check_configuration()

    async def __aenter__(self) -> Self:
        if self._task is not None:
            raise CleanupError("Publisher cannot be shared")
        self._task = asyncio.current_task()
        return self

    @contextmanager
    def batch(self) -> Iterator[None]:
        self.check_owner()
        if self._in_batch:
            raise CleanupError("Publisher batch already active")
        self._in_batch = True
        try:
            yield
        finally:
            self._in_batch = False

    def _detach(self) -> None:
        generation, self._generation = self._generation, None
        if generation is not None:
            generation.valid = False
            _observe("retiring", generation.number)
            self._cleanup = asyncio.create_task(generation.close())

    async def _retire(self) -> None:
        self._detach()
        if self._cleanup is not None:
            try:
                await asyncio.shield(self._cleanup)
            except asyncio.CancelledError:
                # The outer scope joins after transaction rollback, before exiting.
                self._stopped = True
                raise
            except CleanupError:
                self._stopped = True
                self._cleanup = None
                raise
            self._cleanup = None

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self._stopped = True
        self._detach()
        cleanup = self._cleanup
        if cleanup is None:
            return
        cancelled = isinstance(exc, asyncio.CancelledError)
        while not cleanup.done():
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                cancelled = True
            except CleanupError:
                break
        self._cleanup = None
        try:
            cleanup.result()
        finally:
            if cancelled:
                raise asyncio.CancelledError

    async def publish(self, row: Outbox, event: PaymentCreatedEvent) -> Outcome:
        self.check_owner()
        self._sending = True
        try:
            return await self._send(row, event)
        except asyncio.CancelledError:
            self._stopped = True
            self._detach()
            raise
        finally:
            self._sending = False

    async def _send(self, row: Outbox, event: PaymentCreatedEvent) -> Outcome:
        if self._generation is not None and not self._generation.valid:
            await self._retire()
        if self._generation is None:
            self._number += 1
            try:
                self._generation = _Generation(self._number, self.channel)
            except Exception:
                _observe("pre_send_failure", self._number, row)
                return "publish_failed"
            try:
                self._generation.connection = await self._generation.broker.connect()
            except Exception:
                # connect may have allocated a transport before returning its handle.
                await self._retire()
                raise CleanupError("Publisher startup incomplete") from None
        generation = self._generation
        if not generation.valid:
            _observe("pre_send_failure", generation.number, row)
            await self._retire()
            return "publish_failed"

        try:
            raw: object = await generation.broker.publish(
                event,
                exchange=PAYMENTS_EXCHANGE,
                routing_key=row.routing_key,
                mandatory=True,
                persist=True,
                message_id=str(row.id),
            )
        except DeliveryError as exc:
            category = "nack" if type(exc.frame) is Basic.Nack else "unknown"
        except Exception:
            category = "unknown"
        else:
            try:
                category = _classify(raw, row)
            except Exception:
                category = "correlation_mismatch"

        if self._generation is not generation or not generation.valid:
            category = "correlation_mismatch"
        if category == "ack":
            return "confirmed"
        _observe(category, generation.number, row)
        if category == "no_route":
            return "publish_failed"
        await self._retire()
        return "publish_unknown"


async def _process(session: AsyncSession, row: Outbox, policy: OutboxSettings, owner: Publisher) -> None:
    reason = "limit_reached"
    if row.attempts < policy.max_failures:
        try:
            event = stored_event(row)
        except Exception:
            reason = "invalid_event"
        else:
            reason = await owner.publish(row, event)
            if reason == "publish_unknown":
                row.publication_uncertain = True
            elif reason == "confirmed":
                row.status = OutboxStatus.PUBLISHED
                row.published_at = datetime.now(UTC)
                row.last_error = None
                return

        row.last_error = reason
        row.attempts += 1
        if row.attempts < policy.max_failures:
            delay = exponential_delay(row.attempts, policy.base_delay, policy.max_delay)
            row.available_at = datetime.now(UTC) + timedelta(seconds=delay)
            logger.warning("outbox %s: %s, proposed retry after %.1fs", row.id, reason, delay)
            return
    elif row.last_error not in ("invalid_event", "publish_failed", "publish_unknown"):
        row.last_error = reason

    row.status = OutboxStatus.QUARANTINED
    row.quarantine_reason = reason
    row.quarantined_at = await session.scalar(select(func.clock_timestamp()))


async def publish_batch(owner: Publisher | None = None) -> int:
    if owner is None:
        async with Publisher() as scoped:
            return await publish_batch(scoped)
    with owner.batch():
        return await _publish_batch(owner)


async def _publish_batch(owner: Publisher) -> int:
    policy = settings.outbox
    confirmations: list[dict[str, object]] = []
    async with SessionFactory() as session, session.begin():
        rows = await OutboxRepository(session).lock_pending(policy.batch_size, policy.max_failures)
        for row in rows:
            await _process(session, row, policy, owner)
            if row.status == OutboxStatus.QUARANTINED:
                confirmations.append({"event": "outbox_quarantined", **quarantine_fields(row)})
            elif row.status == OutboxStatus.PENDING:
                confirmations.append(
                    {
                        "event": "outbox_retry_committed",
                        "outbox_id": str(row.id),
                        "attempts": row.attempts,
                        "reason": row.last_error,
                        "publication_uncertain": row.publication_uncertain,
                    }
                )

    for fields in confirmations:
        logger.warning("%s", json.dumps(fields))
    return len(rows)


async def run(stop: asyncio.Event) -> None:
    logger.info(
        "Outbox relay started batch=%d max_failures=%d", settings.outbox.batch_size, settings.outbox.max_failures
    )
    async with Publisher() as owner:
        await _poll(stop, owner)


async def _poll(stop: asyncio.Event, owner: Publisher) -> None:
    while not stop.is_set():
        try:
            published = await publish_batch(owner)
        except CleanupError:
            raise
        except Exception:
            logger.error("outbox_batch_failed_or_commit_unknown")
            published = 0

        if published == 0:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=settings.outbox.poll_interval)


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        if sys.platform == "win32":
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop.set))
        else:
            loop.add_signal_handler(sig, stop.set)

    try:
        await ensure_topology()
        await run(stop)
    finally:
        await engine.dispose()
        logger.info("Outbox relay has stopped")


if __name__ == "__main__":
    asyncio.run(main())
