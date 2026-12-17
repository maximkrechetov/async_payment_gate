"""Allow terminal destination failures without exhausting delivery budgets."""

import sqlalchemy as sa

from alembic import op

revision = "0003_webhook_destination_policy"
down_revision = "0002_webhook_deliveries"
branch_labels = None
depends_on = None

_SHAPE = (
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
)
_EXHAUSTED = "reserved_attempts = max_attempts AND last_outcome IN ('unsuccessful','unknown')"
_TERMINAL = "'policy_rejected','resolution_failed'"


def _replace_checks(*, allow_rejection: bool) -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("LOCK TABLE webhook_deliveries IN ACCESS EXCLUSIVE MODE")
    outcomes = "'success','unsuccessful','unknown'"
    failed = _EXHAUSTED
    if allow_rejection:
        outcomes += f",{_TERMINAL}"
        failed = f"(({_EXHAUSTED}) OR (reserved_attempts >= 1 AND last_outcome IN ({_TERMINAL})))"
    elif op.get_bind().scalar(
        sa.text(f"SELECT EXISTS (SELECT FROM webhook_deliveries WHERE last_outcome IN ({_TERMINAL}))")
    ):
        raise RuntimeError("Downgrade would invalidate terminal webhook outcomes")

    outcome = op.f("ck_webhook_deliveries_outcome")
    shape = op.f("ck_webhook_deliveries_shape")
    op.drop_constraint(outcome, "webhook_deliveries", type_="check")
    op.drop_constraint(shape, "webhook_deliveries", type_="check")
    op.create_check_constraint(outcome, "webhook_deliveries", f"last_outcome IS NULL OR last_outcome IN ({outcomes})")
    op.create_check_constraint(shape, "webhook_deliveries", f"{_SHAPE}{failed})")


def upgrade() -> None:
    _replace_checks(allow_rejection=True)


def downgrade() -> None:
    _replace_checks(allow_rejection=False)
