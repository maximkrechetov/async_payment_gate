# Migration instructions

## Context and invariants

- `env.py` uses PostgresSettings().dsn, Base.metadata and an async engine.
- Preserve session-level advisory lock MIGRATION_LOCK_KEY = 0x5041594D,
  including commit after acquisition and unlock in finally on the same connection.
- Preserve online type/server-default comparison; review generated diffs manually.
- `versions/0001_initial.py` creates payments, outbox and PostgreSQL enums.
  Add a new revision for schema changes; do not rewrite applied history.
- Keep enum names and stored values aligned with app/db/models.py:
  currency (RUB, USD, EUR), payment_status (pending, succeeded, failed),
  webhook_status (pending, delivered, failed), outbox_status (pending, published).
- Preserve explicit enum creation/drop ordering and avoid duplicate type creation.
- Preserve Numeric(18, 2), positive amount constraint, unique idempotency key,
  JSONB metadata/payload, timezone-aware timestamps, outbox foreign key with
  ON DELETE CASCADE and partial ix_outbox_pending index.
- Consider lock duration, existing rows, server defaults and compatibility
  with running API/consumer/outbox processes before changing schema.

## Safety and verification

- Confirm the actual DSN points to a disposable database before running Alembic;
  env.py overrides the configured URL from PostgresSettings.
- Review revision history and generated operations before applying changes.
- Test upgrade head on a fresh PostgreSQL instance and upgrade from the prior
  revision with representative data when applicable.
- Test downgrade only on disposable data; initial downgrade drops both tables.
- Run tests/test_payments_db.py and relevant API/outbox integration tests.
- test_enum_schema_parity checks enum type names, not all labels or constraints;
  add targeted checks for changed labels, defaults, indexes and constraints.
- Report irreversible changes and unverified migration paths.
