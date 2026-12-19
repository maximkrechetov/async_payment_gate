import uuid
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any

from sqlalchemy import (
    DOUBLE_PRECISION,
    BigInteger,
    CheckConstraint,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ENUM as PgEnum
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base


class Currency(StrEnum):
    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


class PaymentStatus(StrEnum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class WebhookStatus(StrEnum):
    PENDING = "pending"
    DELIVERED = "delivered"
    FAILED = "failed"


class WebhookDeliveryState(StrEnum):
    PENDING = "pending"
    IN_FLIGHT = "in_flight"
    DELIVERED = "delivered"
    FAILED = "failed"


class WebhookOutcome(StrEnum):
    POLICY_REJECTED = "policy_rejected"
    RESOLUTION_FAILED = "resolution_failed"
    SUCCESS = "success"
    UNSUCCESSFUL = "unsuccessful"
    UNKNOWN = "unknown"


class OutboxStatus(StrEnum):
    PENDING = "pending"
    PUBLISHED = "published"
    QUARANTINED = "quarantined"


class Payment(Base):
    __tablename__ = "payments"
    __table_args__ = (CheckConstraint("amount > 0", name="amount_positive"),)

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 2))
    currency: Mapped[Currency] = mapped_column(
        PgEnum(
            Currency,
            name="currency",
            values_callable=lambda e: [i.value for i in e],
            create_type=True,
        )
    )
    description: Mapped[str | None] = mapped_column(String(500))

    meta: Mapped[dict[str, Any]] = mapped_column("metadata", JSONB, default=dict, server_default=text("'{}'::jsonb"))
    status: Mapped[PaymentStatus] = mapped_column(
        PgEnum(
            PaymentStatus,
            name="payment_status",
            values_callable=lambda e: [i.value for i in e],
            create_type=True,
        ),
        default=PaymentStatus.PENDING,
        server_default=PaymentStatus.PENDING.value,
        index=True,
    )
    idempotency_key: Mapped[str] = mapped_column(String(255), unique=True)
    webhook_url: Mapped[str] = mapped_column(String(2048))

    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default=text("0"))
    error: Mapped[str | None] = mapped_column(Text)

    webhook_status: Mapped[WebhookStatus] = mapped_column(
        PgEnum(
            WebhookStatus,
            name="webhook_status",
            values_callable=lambda e: [i.value for i in e],
            create_type=True,
        ),
        default=WebhookStatus.PENDING,
        server_default=WebhookStatus.PENDING.value,
    )
    webhook_attempts: Mapped[int] = mapped_column(Integer, default=0, server_default=text("0"))
    webhook_error: Mapped[str | None] = mapped_column(Text)
    webhook_delivered_at: Mapped[datetime | None] = mapped_column()

    created_at: Mapped[datetime] = mapped_column(server_default=func.now(), index=True)
    processed_at: Mapped[datetime | None] = mapped_column()


class WebhookDelivery(Base):
    __tablename__ = "webhook_deliveries"
    __table_args__ = (
        CheckConstraint(
            "max_attempts >= 1 AND reserved_attempts BETWEEN 0 AND max_attempts",
            name="budget",
        ),
        CheckConstraint(
            "base_delay_seconds >= 0 AND base_delay_seconds < 'Infinity'::double precision",
            name="delay",
        ),
        CheckConstraint(
            "last_outcome IS NULL OR last_outcome IN "
            "('success','unsuccessful','unknown','policy_rejected','resolution_failed')",
            name="outcome",
        ),
        CheckConstraint(
            "(state = 'pending' AND available_at IS NOT NULL AND owner_token IS NULL "
            "AND finished_at IS NULL AND reserved_attempts < max_attempts AND "
            "((reserved_attempts = 0 AND last_outcome IS NULL) OR "
            "(reserved_attempts > 0 AND last_outcome IS NOT NULL "
            "AND last_outcome IN ('unsuccessful','unknown')))) OR "
            "(state = 'in_flight' AND available_at IS NOT NULL AND owner_token IS NOT NULL "
            "AND finished_at IS NULL AND reserved_attempts >= 1 AND "
            "((reserved_attempts = 1 AND last_outcome IS NULL) OR "
            "(reserved_attempts > 1 AND last_outcome IS NOT NULL "
            "AND last_outcome IN ('unsuccessful','unknown')))) OR "
            "(state = 'delivered' AND available_at IS NULL AND owner_token IS NULL "
            "AND finished_at IS NOT NULL AND reserved_attempts >= 1 "
            "AND last_outcome IS NOT DISTINCT FROM 'success') OR "
            "(state = 'failed' AND available_at IS NULL AND owner_token IS NULL "
            "AND finished_at IS NOT NULL AND last_outcome IS NOT NULL AND "
            "((reserved_attempts = max_attempts AND last_outcome IN ('unsuccessful','unknown')) OR "
            "(reserved_attempts >= 1 AND last_outcome IN ('policy_rejected','resolution_failed'))))",
            name="shape",
        ),
        Index(
            "ix_webhook_deliveries_available",
            "available_at",
            "payment_id",
            postgresql_where=text("state IN ('pending','in_flight')"),
        ),
    )

    payment_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("payments.id", name="fk_webhook_deliveries_payment_id", ondelete="RESTRICT"), primary_key=True
    )
    state: Mapped[str] = mapped_column(Text, server_default=WebhookDeliveryState.PENDING)
    reserved_attempts: Mapped[int] = mapped_column(Integer, server_default=text("0"))
    max_attempts: Mapped[int] = mapped_column(Integer)
    base_delay_seconds: Mapped[float] = mapped_column(DOUBLE_PRECISION)
    available_at: Mapped[datetime | None] = mapped_column(server_default=func.clock_timestamp())
    owner_token: Mapped[uuid.UUID | None] = mapped_column()
    last_outcome: Mapped[str | None] = mapped_column(Text)
    finished_at: Mapped[datetime | None] = mapped_column()
    created_at: Mapped[datetime] = mapped_column(server_default=func.clock_timestamp())


_OUTBOX_CODES = "('invalid_event','publish_failed','publish_unknown','limit_reached')"


class Outbox(Base):
    __tablename__ = "outbox"
    __table_args__ = (
        CheckConstraint("status::text IN ('pending','published','quarantined')", name="ck_outbox_outbox_status"),
        CheckConstraint("attempts >= 0 AND redrive_generation >= 0", name="counters"),
        CheckConstraint(
            "(status::text = 'quarantined' AND quarantined_at IS NOT NULL AND quarantine_reason IS NOT NULL "
            f"AND quarantine_reason IN {_OUTBOX_CODES} AND last_error IS NOT NULL AND last_error IN {_OUTBOX_CODES} "
            "AND attempts >= 1 AND published_at IS NULL) OR "
            "(status::text IN ('pending','published') AND quarantined_at IS NULL AND quarantine_reason IS NULL)",
            name="quarantine",
        ),
        Index(
            "ix_outbox_pending",
            "status",
            "available_at",
            postgresql_where=text("status = 'pending'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    event_type: Mapped[str] = mapped_column(String(100))
    routing_key: Mapped[str] = mapped_column(String(100))
    payment_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("payments.id", ondelete="CASCADE"), index=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)

    status: Mapped[OutboxStatus] = mapped_column(
        PgEnum(
            OutboxStatus,
            name="outbox_status",
            values_callable=lambda e: [i.value for i in e],
            create_type=True,
        ),
        default=OutboxStatus.PENDING,
        server_default=OutboxStatus.PENDING.value,
    )
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default=text("0"))
    available_at: Mapped[datetime] = mapped_column(server_default=func.now())
    last_error: Mapped[str | None] = mapped_column(Text)

    created_at: Mapped[datetime] = mapped_column(server_default=func.now())
    published_at: Mapped[datetime | None] = mapped_column()
    quarantined_at: Mapped[datetime | None] = mapped_column()
    quarantine_reason: Mapped[str | None] = mapped_column(String(32))
    redrive_generation: Mapped[int] = mapped_column(BigInteger, default=0, server_default=text("0"))
    publication_uncertain: Mapped[bool] = mapped_column(default=False, server_default=text("false"))


class OutboxRedrive(Base):
    """Receipt for a closed generation. Its history survives payment deletion."""

    __tablename__ = "outbox_redrives"
    __table_args__ = (
        UniqueConstraint("outbox_id", "generation"),
        CheckConstraint("generation >= 0 AND generation < 9223372036854775807", name="generation"),
        CheckConstraint("failure_count >= 1", name="failures"),
        CheckConstraint(f"quarantine_reason IN {_OUTBOX_CODES}", name="quarantine_reason"),
        CheckConstraint(f"last_failure_code IN {_OUTBOX_CODES}", name="failure_code"),
        CheckConstraint(
            "reason IN ('broker_restored','configuration_corrected','manual_reconciliation')", name="reason"
        ),
    )

    request_id: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    outbox_id: Mapped[uuid.UUID]
    generation: Mapped[int] = mapped_column(BigInteger)
    event_id: Mapped[uuid.UUID]
    failure_count: Mapped[int]
    quarantined_at: Mapped[datetime]
    quarantine_reason: Mapped[str] = mapped_column(String(32))
    last_failure_code: Mapped[str] = mapped_column(String(32))
    publication_uncertain: Mapped[bool]
    reason: Mapped[str] = mapped_column(String(32))
    db_role: Mapped[str] = mapped_column(Text, server_default=text("current_user"))
    redriven_at: Mapped[datetime] = mapped_column(server_default=func.clock_timestamp())
