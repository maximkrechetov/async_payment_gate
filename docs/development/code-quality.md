# Code quality

Use the task runner and [quality gates](quality-gates.md) from the repository root; select targeted tests as needed. Ruff targets py313, line length 120; mypy uses strict mode and Pydantic plugin with test overrides. `pyproject.toml` is authoritative. Record passed, failed, blocked and skipped checks; do not claim unrun tests passed.

For schema changes use a new reviewed Alembic revision. Online migrations use async NullPool and session-level PostgreSQL advisory lock; compare types and server defaults. Verify upgrades on disposable DBs, including existing schema. Evidence: `pyproject.toml`, `alembic/env.py`.
