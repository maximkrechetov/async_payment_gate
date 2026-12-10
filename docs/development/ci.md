# Continuous integration

The CI workflow is defined in `.github/workflows/ci.yml`. Push, pull request and manual events trigger independent Quality and Integration jobs on GitHub-hosted Ubuntu runners. Both must pass for full CI verification.

## Checks

- Quality: `uv run --locked python scripts/tasks.py check --json-report quality-report.json`.
- Integration: `uv run --locked python scripts/tasks.py test-integration --json-report integration-report.json`.

Both jobs install Python 3.13 and synchronize locked dependencies. The integration task performs its own Docker preflight. Testcontainers owns disposable PostgreSQL and RabbitMQ containers; do not add Compose or CI service containers merely to make tests pass. No production credentials, deployment or persistent database access are required.

## Evidence

Inspect job logs and download the separate JSON artifacts from the workflow run. Reports are retained for 14 days. Upload is attempted even after failure; a missing report can indicate failure before the runner started or report creation failed. Artifact upload does not override a failed check. The runner uses temporary JUnit XML to confirm pytest execution and records pass and skip counts in the v1 JSON detail text. Use job logs for skip reasons and deselection. The two jobs run separate pytest invocations.

## Merge policy

The active [Master Quality Gates ruleset](https://github.com/maximkrechetov/async_payment_gate/rules/29160455) applies to the default branch, `master`. It requires a pull request with zero required human approvals, plus passing `Quality` and `Integration` checks from GitHub Actions (App ID `15368`). The branch must be up to date before merging. The ruleset blocks force pushes and branch deletion and has an empty bypass list.

The GitHub API confirmed the active configuration and effective branch rules. Practical verification through the stabilization closure pull request is pending. Commit, push, merge and deployment require explicit maintainer approval.

## Troubleshooting

Check dependency synchronization, mypy target configuration, Docker availability and test fixture isolation. The RabbitMQ fixture publishes AMQP port 5672 and Management API port 15672 from one disposable container. Both clients use the ports assigned by Testcontainers. The Management API request bypasses environment proxies. See `tests/conftest.py` for the setup and `tests/test_rabbit.py` for broker scenarios.

Actions use major-version tags, not immutable commit hashes. Review and pin verified SHAs if required by repository policy. Dependency caching is initially disabled for simplicity. CI does not deploy or publish packages.
