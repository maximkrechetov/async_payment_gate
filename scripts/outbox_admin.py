"""Trusted local administration only. The relay is the sole publisher."""

import argparse
import asyncio
import json
import sys
from datetime import datetime
from typing import Never
from uuid import UUID

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db.models import OutboxRedrive
from app.db.session import SessionFactory, engine
from app.repositories.outbox import OutboxRepository, RedriveRefused, RedriveRequest, quarantine_fields


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> Never:
        # argparse's default error can echo arbitrary command-line input.
        raise RedriveRefused("invalid_arguments")


def _cursor(value: str) -> tuple[datetime, UUID]:
    stamp, key = value.split(",", 1)
    timestamp = datetime.fromisoformat(stamp)
    if timestamp.tzinfo is None:
        raise ValueError
    return timestamp, UUID(key)


def _parse(argv: list[str]) -> argparse.Namespace:
    parser = _Parser(allow_abbrev=False)
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("count")
    inventory = commands.add_parser("list", allow_abbrev=False)
    inventory.add_argument("--limit", type=int, default=100)
    inventory.add_argument("--after", type=_cursor)
    redrive = commands.add_parser("redrive", allow_abbrev=False)
    redrive.add_argument("--outbox-id", type=UUID, required=True)
    redrive.add_argument("--request-id", type=UUID, required=True)
    redrive.add_argument("--generation", type=int, required=True)
    redrive.add_argument(
        "--reason", choices=("broker_restored", "configuration_corrected", "manual_reconciliation"), required=True
    )
    redrive.add_argument("--ack-possible-duplicate", action="store_true", required=True)
    args = parser.parse_args(argv)
    if args.action == "list" and not 1 <= args.limit <= 500:
        raise RedriveRefused("invalid_limit")
    if args.action == "redrive" and not 0 <= args.generation < 2**63 - 1:
        raise RedriveRefused("invalid_generation")
    return args


def _receipt(entry: OutboxRedrive) -> dict[str, object]:
    return dict(
        request_id=str(entry.request_id),
        outbox_id=str(entry.outbox_id),
        generation=entry.generation,
        new_generation=entry.generation + 1,
        redriven_at=entry.redriven_at.isoformat(),
    )


async def _change(request: RedriveRequest, factory: async_sessionmaker[AsyncSession]) -> int:
    committing = False
    try:
        # Close the session independently even when transaction exit raises.
        async with factory() as session, session.begin():
            receipt = _receipt(await OutboxRepository(session).redrive(request))
            committing = True
    except RedriveRefused:
        raise
    except Exception as exc:
        # A concurrent request can win the unique key even with different payment locks.
        conflict = isinstance(exc, IntegrityError) and not committing
        if not committing and not conflict:
            raise
        try:
            async with factory() as fresh:
                existing = await OutboxRepository(fresh).receipt(request)
                if existing:
                    print(json.dumps(_receipt(existing)))
                    return 0
        except RedriveRefused:
            raise
        except Exception:
            if not committing:
                raise
        if committing:
            print(json.dumps({"error": "commit_unknown", "request_id": str(request.request_id)}))
            return 3
        raise
    print(json.dumps(receipt))
    return 0


async def execute(argv: list[str], factory: async_sessionmaker[AsyncSession]) -> int:
    try:
        args = _parse(argv)
        if args.action == "redrive":
            request = RedriveRequest(args.request_id, args.outbox_id, args.generation, args.reason)
            return await _change(request, factory)
        async with factory() as session:
            repo = OutboxRepository(session)
            if args.action == "count":
                print(json.dumps({"count": await repo.quarantine_count()}))
            else:
                print(json.dumps([quarantine_fields(r) for r in await repo.quarantined(args.limit, args.after)]))
        return 0
    except RedriveRefused as exc:
        print(json.dumps({"error": str(exc)}))
        return 2
    except Exception:
        print(json.dumps({"error": "operation_failed"}))
        return 1


async def main() -> int:
    try:
        return await execute(sys.argv[1:], SessionFactory)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
