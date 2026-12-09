---
name: database-migration
description: Plan, create or review Alembic migrations for PostgreSQL models, enum values, constraints, indexes, monetary precision or data backfills.
---

# Database Migration

Follow applicable AGENTS.md instructions. For analysis-only requests, do not edit files.

## Workflow

1. Read `alembic/AGENTS.md`, `app/db/models.py`, `app/db/base.py`, `alembic/env.py` and revision history. Identify schema and data changes separately.
2. Inspect existing constraints, enum labels, defaults, indexes and affected queries. Preserve monetary precision and idempotency uniqueness. Assess locks, deployment compatibility and data loss.
3. Confirm the effective target comes from `PostgresSettings().dsn`, not merely alembic.ini. Never print credentials. Use only a confirmed disposable/local database; ask approval for destructive changes.
4. Preserve advisory lock behavior in `alembic/env.py`. Create a new revision; never rewrite applied revisions. If autogenerating, review all operations and remove unrelated drift. Handle PostgreSQL enum changes explicitly where needed.
5. Test upgrade from the previous revision with representative data and a fresh upgrade to head. Test downgrade only when safe; state irreversible effects. Verify actual enum labels, constraints and indexes rather than relying solely on `test_enum_schema_parity`.
6. Update models and affected tests together; document deployment ordering and rollback limitations.

## Verification
On a confirmed disposable database, run `uv run alembic heads`, `uv run alembic upgrade head` and relevant integration tests. Never run downgrade or cleanup against shared data.
