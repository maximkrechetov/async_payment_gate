"""Durable webhook deliveries

Revision ID: 0002_webhook_deliveries
Revises: 0001_initial
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0002_webhook_deliveries"
down_revision: str | None = "0001_initial"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "webhook_deliveries",
        sa.Column("payment_id", sa.Uuid(), nullable=False),
        sa.Column("state", sa.Text(), nullable=False, server_default="pending"),
        sa.Column("reserved_attempts", sa.Integer(), nullable=False, server_default=sa.text("0")),
        sa.Column("max_attempts", sa.Integer(), nullable=False),
        sa.Column("base_delay_seconds", sa.DOUBLE_PRECISION(), nullable=False),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=True, server_default=sa.func.clock_timestamp()),
        sa.Column("owner_token", sa.Uuid(), nullable=True),
        sa.Column("last_outcome", sa.Text(), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.clock_timestamp()),
        sa.PrimaryKeyConstraint("payment_id", name=op.f("pk_webhook_deliveries")),
        sa.ForeignKeyConstraint(
            ["payment_id"], ["payments.id"], name=op.f("fk_webhook_deliveries_payment_id"), ondelete="RESTRICT"
        ),
        sa.CheckConstraint(
            "max_attempts >= 1 AND reserved_attempts BETWEEN 0 AND max_attempts",
            name=op.f("ck_webhook_deliveries_budget"),
        ),
        sa.CheckConstraint(
            "base_delay_seconds >= 0 AND base_delay_seconds < 'Infinity'::double precision",
            name=op.f("ck_webhook_deliveries_delay"),
        ),
        sa.CheckConstraint(
            "last_outcome IS NULL OR last_outcome IN ('success','unsuccessful','unknown')",
            name=op.f("ck_webhook_deliveries_outcome"),
        ),
        sa.CheckConstraint(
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
            "AND finished_at IS NOT NULL AND reserved_attempts = max_attempts "
            "AND last_outcome IS NOT NULL AND last_outcome IN ('unsuccessful','unknown'))",
            name=op.f("ck_webhook_deliveries_shape"),
        ),
    )
    op.create_index(
        "ix_webhook_deliveries_available",
        "webhook_deliveries",
        ["available_at", "payment_id"],
        postgresql_where=sa.text("state IN ('pending','in_flight')"),
    )


def downgrade() -> None:
    op.drop_index("ix_webhook_deliveries_available", table_name="webhook_deliveries")
    op.drop_table("webhook_deliveries")
