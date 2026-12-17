import asyncio
import logging
import signal
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from time import monotonic
from uuid import uuid4

from pydantic_settings import SettingsError
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import (
    WEBHOOK_OWNERSHIP_MARGIN,
    PostgresSettings,
    WebhookWorkerSettings,
    settings,
)
from app.db.models import WebhookDelivery, WebhookOutcome
from app.repositories.webhook_deliveries import (
    Reservation,
    claim_due,
    complete_delivery,
    dispatch_payload,
)
from app.services.webhook import DeliveryResult, WebhookNotifier
from app.services.webhook_transport import SecureSender, resolving

logger = logging.getLogger(__name__)

POOL_TIMEOUT = 5.0
DB_OPERATION_DEADLINE = 5.0


def configure_worker_logging() -> None:
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def create_worker_engine(postgres: PostgresSettings, concurrency: int) -> AsyncEngine:
    return create_async_engine(
        postgres.dsn,
        echo=postgres.echo,
        pool_pre_ping=True,
        pool_size=concurrency,
        max_overflow=0,
        pool_timeout=POOL_TIMEOUT,
        isolation_level="READ COMMITTED",
    )


class WebhookWorker:
    def __init__(
        self,
        sessions: async_sessionmaker[AsyncSession],
        notifier: WebhookNotifier,
        config: WebhookWorkerSettings,
    ) -> None:
        self._sessions = sessions
        self._notifier = notifier
        self._config = config

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[AsyncSession]:
        async with self._sessions() as session:
            await session.connection()
            async with asyncio.timeout(DB_OPERATION_DEADLINE):
                await session.execute(
                    text("SELECT set_config('lock_timeout', '2s', true), set_config('statement_timeout', '3s', true)")
                )
                yield session
                await session.commit()

    async def run_once(self) -> bool:
        """Use one free slot for one due job and at most one HTTP request."""
        reservation = None
        try:
            async with self._transaction() as session:
                reservation = await claim_due(session, uuid4(), self._config.lease_duration)
        except (SQLAlchemyError, OSError) as exc:
            logger.warning("Webhook worker DB operation failed (%s)", type(exc).__name__)
            if reservation is None:
                return False
            # The claim write may have committed despite the exception.

        if reservation is None:
            return False

        try:
            async with self._transaction() as session:
                request = await dispatch_payload(
                    session, reservation, self._config.attempt_deadline + WEBHOOK_OWNERSHIP_MARGIN
                )
        except (SQLAlchemyError, OSError) as exc:
            logger.warning("Webhook worker DB operation failed (%s)", type(exc).__name__)
            return False
        if request is None:
            return True

        started = monotonic()
        phase = resolving.set(False)
        try:
            async with asyncio.timeout(self._config.attempt_deadline):
                result = await self._notifier.send(request)
        except TimeoutError:
            if resolving.get():
                result = DeliveryResult(WebhookOutcome.UNSUCCESSFUL, "dns_timeout")
            else:
                result = DeliveryResult(WebhookOutcome.UNKNOWN, "http_attempt_deadline")
        finally:
            resolving.reset(phase)

        return await self._persist(reservation, result, monotonic() - started)

    async def _persist(self, reservation: Reservation, result: DeliveryResult, elapsed: float) -> bool:
        # A fresh second guarded write reconciles an ambiguous first commit.
        # The repository refuses already-completed or superseded claims.
        for _ in range(2):
            try:
                async with self._transaction() as session:
                    changed = await complete_delivery(session, reservation, result.outcome, result.error)
            except (SQLAlchemyError, OSError) as exc:
                logger.warning("Webhook worker DB operation failed (%s)", type(exc).__name__)
                continue
            if changed:
                logger.info(
                    "Webhook payment %s attempt=%d outcome=%s http_seconds=%.3f",
                    reservation.payment_id,
                    reservation.attempt,
                    result.outcome.value,
                    elapsed,
                )
            return True
        return False

    async def _slot(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            progressed = await self.run_once()
            if not progressed:
                with suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), self._config.poll_interval)

    async def run(self, stop: asyncio.Event, *, ready: asyncio.Event | None = None) -> None:
        async with self._transaction() as session:
            await session.execute(select(WebhookDelivery.payment_id).limit(0))
        async with asyncio.TaskGroup() as group:
            if ready is not None:
                ready.set()
            tasks = [group.create_task(self._slot(stop)) for _ in range(self._config.concurrency)]
            await stop.wait()
            _, pending = await asyncio.wait(tasks, timeout=self._config.attempt_deadline + WEBHOOK_OWNERSHIP_MARGIN)
            for task in pending:
                task.cancel()


async def main() -> None:
    try:
        config = WebhookWorkerSettings()
    except (ValueError, SettingsError):
        raise RuntimeError("invalid webhook worker configuration") from None
    config.validate_compatibility(settings.postgres, settings.webhook)
    engine = create_worker_engine(settings.postgres, config.concurrency)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    def request_shutdown(signum: int, frame: object) -> None:
        loop.call_soon_threadsafe(stop.set)

    previous_handlers = {sig: signal.signal(sig, request_shutdown) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        sender = SecureSender(config, settings.webhook.timeout)
        try:
            worker = WebhookWorker(
                async_sessionmaker(engine, expire_on_commit=False, autoflush=False),
                WebhookNotifier(sender, settings.webhook),
                config,
            )
            await worker.run(stop)
        finally:
            sender.close()
    finally:
        for sig, previous in previous_handlers.items():
            signal.signal(sig, previous)
        await engine.dispose()


if __name__ == "__main__":
    configure_worker_logging()
    asyncio.run(main())
