# Local quality gates

Run from the repository root with Python 3.13+ and uv. Use `uv sync --locked` to prepare dependencies when authorized. The runner does not update the lockfile intentionally; uv may synchronize the environment.

## Commands

```sh
uv run --locked python scripts/tasks.py doctor
uv run --locked python scripts/tasks.py doctor --require-docker
uv run --locked python scripts/tasks.py validate-ai
uv run --locked python scripts/tasks.py check
uv run --locked python scripts/tasks.py check-all
uv run --locked python scripts/tasks.py check-all --json-report quality-report.json
```

`check` requires lint, format, configured mypy scope, non-integration tests and [AI infrastructure validation](ai-validation.md). `check-all` adds Docker preflight and integration tests as a separate pytest invocation. `test-all` retains the single full pytest invocation and requires Docker. Targeted commands remain valid. A split suite is not evidence of a single combined pytest run.

## Configuration

Ensure `[tool.mypy]` has an explicit `files` setting. Suggested scope: `files = ["app", "tests", "scripts", "alembic"]`. Review existing local scope before changing it. Do not weaken strictness to obtain a pass.

Keep Ruff's existing Markdown and code-example formatting policy. If a README example fails, inspect the actual diff and format the example without changing its behavior. Do not exclude README or disable checks merely to obtain a pass. Formatting checks do not edit files.

## Evidence and limits

- PASSED: the command returned zero. A pytest task also needs consistent JUnit evidence of at least one passing case.
- FAILED: command returned nonzero; diagnose the cause from its output.
- BLOCKED: a required preflight or process launch failed.
- SKIPPED: a task was not executed, or an optional Docker capability was unavailable during doctor.

A required blocked task returns nonzero. The runner returns the first FAILED code if any, otherwise 3 for BLOCKED, otherwise 0. Parent interruption during tasks returns 130.

Every pytest task writes JUnit XML to a fresh temporary directory that the runner cleans up. A nonzero pytest exit remains FAILED, including exit 5 for no tests collected. With exit 0, missing, malformed or contradictory evidence and reports with no passing cases are BLOCKED. Partial skips are allowed when at least one case passes and the runner records pass and skip counts in `detail`. The skip count follows pytest's JUnit representation, which can include expected failures. JUnit does not record deselected tests. Use pytest output for deselection and skip reasons.

JSON schema v1 is unchanged. It records individual status, exit code, command and detail. Pytest counts appear in detail text, with no new structured count fields. A blocked evidence check can accompany child exit 0. An optional JSON report write failure returns nonzero. Keep generated reports out of version control. A passed test task shows that selected cases ran and at least one passed. Full acceptance still depends on required scenarios, review, isolation and any other criteria recorded in the plan.

Docker CLI availability is not proof of Testcontainers connectivity, image availability or safe isolation. Verify the target is disposable and authorized before integration tests. The runner does not enforce isolation or inspect credentials. It does not start Docker or application services during preflight. Python and uv probes occur inside the runner; if the outer uv invocation fails, no runner report is produced.

Use the full gate for changes affecting persistence, messaging, concurrency or migrations. A local gate pass does not replace required integration evidence. Record actual results in persistent plans and report remaining blockers.
