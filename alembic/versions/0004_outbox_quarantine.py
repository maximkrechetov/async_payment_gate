"""Preserve exhausted outbox events and independent redrive receipts."""

import sqlalchemy as sa

from alembic import op

revision = "0004_outbox_quarantine"
down_revision = "0003_webhook_destination_policy"
branch_labels = None
depends_on = None

_CODES = "('invalid_event','publish_failed','publish_unknown','limit_reached')"
_STATUS_CHECK = "ck_outbox_ck_outbox_outbox_status"


def _preflight() -> None:
    # Let the server parse the 0001 check again, avoiding version-specific deparser formatting.
    op.execute(
        "ALTER TABLE outbox ADD CONSTRAINT expected_0001_status CHECK (status IN ('pending','published')) NOT VALID"
    )
    op.execute(
        f"""
        DO $$
        BEGIN
            IF (SELECT array_agg(enumlabel::text ORDER BY enumsortorder) FROM pg_enum
                WHERE enumtypid = 'outbox_status'::regtype) IS DISTINCT FROM ARRAY['pending','published']
               OR NOT EXISTS (
                   SELECT FROM pg_constraint c JOIN pg_constraint expected ON c.conrelid = expected.conrelid
                   WHERE c.conrelid = 'outbox'::regclass AND c.conname = '{_STATUS_CHECK}'
                     AND c.contype = 'c' AND c.convalidated AND c.conenforced
                     AND expected.conname = 'expected_0001_status'
                     AND pg_get_expr(c.conbin,c.conrelid) = pg_get_expr(expected.conbin,expected.conrelid)
               )
            THEN RAISE EXCEPTION 'Unexpected outbox status schema';
            END IF;
            IF EXISTS (SELECT FROM outbox WHERE attempts < 0 OR (status = 'pending' AND published_at IS NOT NULL))
            THEN RAISE EXCEPTION 'Incompatible outbox records';
            END IF;
        END
        $$;
        """
    )
    op.drop_constraint(op.f("expected_0001_status"), "outbox", type_="check")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("LOCK TABLE outbox IN ACCESS EXCLUSIVE MODE")
    _preflight()
    op.execute("ALTER TYPE outbox_status ADD VALUE 'quarantined'")
    # PostgreSQL cannot use the new enum value until commit. Compare text throughout this revision.
    status = op.f(_STATUS_CHECK)
    op.drop_constraint(status, "outbox", type_="check")
    op.create_check_constraint(status, "outbox", "status::text IN ('pending','published','quarantined')")
    op.add_column("outbox", sa.Column("quarantined_at", sa.DateTime(timezone=True)))
    op.add_column("outbox", sa.Column("quarantine_reason", sa.String(32)))
    op.add_column(
        "outbox", sa.Column("redrive_generation", sa.BigInteger(), nullable=False, server_default=sa.text("0"))
    )
    # Legacy rows have no admission history. Only subsequent inserts start without recorded ambiguity.
    op.add_column("outbox", sa.Column("publication_uncertain", sa.Boolean(), nullable=False, server_default=sa.true()))
    op.alter_column("outbox", "publication_uncertain", server_default=sa.false())
    op.create_check_constraint("counters", "outbox", "attempts >= 0 AND redrive_generation >= 0")
    op.create_check_constraint(
        "quarantine",
        "outbox",
        "(status::text = 'quarantined' AND quarantined_at IS NOT NULL AND quarantine_reason IS NOT NULL "
        f"AND quarantine_reason IN {_CODES} AND last_error IS NOT NULL AND last_error IN {_CODES} "
        "AND attempts >= 1 AND published_at IS NULL) OR "
        "(status::text IN ('pending','published') AND quarantined_at IS NULL AND quarantine_reason IS NULL)",
    )
    op.create_table(
        "outbox_redrives",
        sa.Column("request_id", sa.Uuid(), primary_key=True),
        sa.Column("outbox_id", sa.Uuid(), nullable=False),
        sa.Column("generation", sa.BigInteger(), nullable=False),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("failure_count", sa.Integer(), nullable=False),
        sa.Column("quarantined_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("quarantine_reason", sa.String(32), nullable=False),
        sa.Column("last_failure_code", sa.String(32), nullable=False),
        sa.Column("publication_uncertain", sa.Boolean(), nullable=False),
        sa.Column("reason", sa.String(32), nullable=False),
        sa.Column("db_role", sa.Text(), nullable=False, server_default=sa.text("current_user")),
        sa.Column("redriven_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.clock_timestamp()),
        sa.UniqueConstraint("outbox_id", "generation"),
        sa.CheckConstraint("generation >= 0 AND generation < 9223372036854775807", name="generation"),
        sa.CheckConstraint("failure_count >= 1", name="failures"),
        sa.CheckConstraint(f"quarantine_reason IN {_CODES}", name="quarantine_reason"),
        sa.CheckConstraint(f"last_failure_code IN {_CODES}", name="failure_code"),
        sa.CheckConstraint(
            "reason IN ('broker_restored','configuration_corrected','manual_reconciliation')", name="reason"
        ),
    )


def downgrade() -> None:
    raise RuntimeError("Outbox quarantine migration is irreversible. Retain the schema and repair forward.")
