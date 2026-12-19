import asyncio
import json
import logging
import signal
from contextlib import suppress
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.broker.core import broker
from app.broker.topology import PAYMENTS_EXCHANGE, ensure_topology
from app.core.config import OutboxSettings, settings
from app.core.retry import exponential_delay
from app.db.models import Outbox, OutboxStatus
from app.db.session import SessionFactory, engine
from app.repositories.outbox import OutboxRepository, quarantine_fields, stored_event

logger = logging.getLogger(__name__)


async def _process(session: AsyncSession, row: Outbox, policy: OutboxSettings) -> None:
    reason = "limit_reached"
    if row.attempts < policy.max_failures:
        try:
            event = stored_event(row)
        except Exception:
            reason = "invalid_event"
        else:
            try:
                await broker.publish(
                    event,
                    exchange=PAYMENTS_EXCHANGE,
                    routing_key=row.routing_key,
                    persist=True,
                    message_id=str(row.id),
                )
            except Exception:
                # The default publisher exposes no reliable evidence of non-admission here.
                reason = "publish_unknown"
                row.publication_uncertain = True
            else:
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


async def publish_batch() -> int:
    policy = settings.outbox
    confirmations = []
    async with SessionFactory() as session, session.begin():
        rows = await OutboxRepository(session).lock_pending(policy.batch_size, policy.max_failures)
        for row in rows:
            await _process(session, row, policy)
            if row.status == OutboxStatus.QUARANTINED:
                confirmations.append(quarantine_fields(row))

    for fields in confirmations:
        logger.warning("%s", json.dumps({"event": "outbox_quarantined", **fields}))
    return len(rows)


async def run(stop: asyncio.Event) -> None:
    logger.info(
        "Outbox relay started batch=%d max_failures=%d", settings.outbox.batch_size, settings.outbox.max_failures
    )
    while not stop.is_set():
        try:
            published = await publish_batch()
        except Exception:
            logger.error("outbox_batch_failed_or_commit_unknown")
            published = 0

        if published == 0:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=settings.outbox.poll_interval)


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    await ensure_topology()
    try:
        async with broker:
            await run(stop)
    finally:
        await engine.dispose()
        logger.info("Outbox relay has stopped")


if __name__ == "__main__":
    asyncio.run(main())
