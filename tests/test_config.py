import pytest
from pydantic import ValidationError

from app.core.config import (
    MAX_RESERVED_ATTEMPTS,
    MAX_WEBHOOK_BACKOFF,
    PostgresSettings,
    Settings,
    WebhookSettings,
    WebhookWorkerSettings,
    get_settings,
    webhook_retry_delay,
)


def test_section_prefixes(monkeypatch) -> None:
    get_settings.cache_clear()
    monkeypatch.setenv("POSTGRES_HOST", "db")
    monkeypatch.setenv("POSTGRES_POOL_SIZE", "42")
    monkeypatch.setenv("RABBITMQ_USER", "payments")
    monkeypatch.setenv("RETRY_MAX_ATTEMPTS", "5")
    monkeypatch.setenv("WEBHOOK_SECRET", "s3cr3t")

    s = Settings()
    assert s.postgres.host == "db"
    assert s.postgres.pool_size == 42
    assert s.rabbitmq.user == "payments"
    assert s.retry.max_attempts == 5
    assert s.webhook.secret == "s3cr3t"
    assert s.postgres.dsn.startswith("postgresql+asyncpg://app:app@db:5432/")


def test_section_is_self_sufficient(monkeypatch) -> None:
    monkeypatch.setenv("POSTGRES_DB", "isolated")
    assert PostgresSettings().db == "isolated"


def test_explicit_kwargs_beat_env(monkeypatch) -> None:
    monkeypatch.setenv("POSTGRES_HOST", "from-env")
    s = Settings(postgres=PostgresSettings(host="from-code"))
    assert s.postgres.host == "from-code"


def test_webhook_worker_defaults_keep_retry_policy() -> None:
    config = WebhookWorkerSettings()
    webhook = WebhookSettings()
    config.validate_compatibility(PostgresSettings(), webhook)
    webhook.validate_retry_policy()

    assert (config.poll_interval, config.concurrency, config.attempt_deadline, config.lease_duration) == (
        1,
        5,
        10,
        30,
    )
    assert webhook.max_attempts == 3
    assert [webhook_retry_delay(webhook.base_delay, attempt) for attempt in (1, 2)] == [1, 2]


def test_invalid_worker_environment_does_not_break_other_components(monkeypatch) -> None:
    monkeypatch.setenv("WEBHOOK_WORKER_CONCURRENCY", "0")
    assert Settings().webhook.max_attempts == 3
    with pytest.raises(ValidationError, match="concurrency"):
        WebhookWorkerSettings()


def test_worker_rejects_insufficient_pool_and_lease() -> None:
    with pytest.raises(ValueError, match="pool size"):
        WebhookWorkerSettings().validate_compatibility(PostgresSettings(pool_size=4), WebhookSettings())
    with pytest.raises(ValueError, match="operation timeout"):
        WebhookWorkerSettings().validate_compatibility(PostgresSettings(), WebhookSettings(timeout=11))
    with pytest.raises(ValueError, match="lease"):
        WebhookWorkerSettings(lease_duration=15).validate_compatibility(PostgresSettings(), WebhookSettings())
    with pytest.raises(ValidationError, match="lease_duration"):
        WebhookWorkerSettings(lease_duration=1e100)
    with pytest.raises(ValidationError, match="attempt_deadline"):
        WebhookWorkerSettings(attempt_deadline=1e100)


def test_webhook_backoff_ceiling_and_overflow_protection() -> None:
    assert webhook_retry_delay(MAX_WEBHOOK_BACKOFF / 2, 2) == MAX_WEBHOOK_BACKOFF
    assert webhook_retry_delay(0, MAX_RESERVED_ATTEMPTS) == 0
    assert webhook_retry_delay(2.0**-1074, 1075) == 1
    with pytest.raises(ValueError, match="365 days"):
        webhook_retry_delay(MAX_WEBHOOK_BACKOFF + 1, 1)
    with pytest.raises(ValueError, match="365 days"):
        webhook_retry_delay(1, MAX_RESERVED_ATTEMPTS)
    with pytest.raises(ValueError, match="365 days"):
        WebhookSettings(max_attempts=MAX_RESERVED_ATTEMPTS).validate_retry_policy()
    with pytest.raises(ValueError, match="PostgreSQL integer"):
        WebhookSettings(max_attempts=MAX_RESERVED_ATTEMPTS + 1).validate_retry_policy()
    with pytest.raises(ValueError, match="finite and nonnegative"):
        WebhookSettings(base_delay=float("nan")).validate_retry_policy()


@pytest.mark.parametrize(
    "value",
    [
        '[{"scheme":"http","port":80}]',
        '[{"scheme":"http","port":"9000"}]',
        '[{"scheme":"https","port":0}]',
        '[{"scheme":"http","port":9000,"port":9001}]',
        '[{"scheme":"http","port":9000},{"scheme":"http","port":9000}]',
        '[{"scheme":"https","port":9000,"other":true}]',
    ],
)
def test_invalid_worker_ports(monkeypatch, value):
    monkeypatch.setenv("WEBHOOK_WORKER_EXTRA_PORTS", value)
    with pytest.raises(ValidationError):
        WebhookWorkerSettings()


@pytest.mark.parametrize("address", ["127.0.0.1", "8.8.8.8", "10.0.0.0/8", "::ffff:10.1.1.1", "fc00::1%eth0", "*"])
def test_invalid_worker_pins(monkeypatch, address):
    monkeypatch.setenv(
        "WEBHOOK_WORKER_DEV_DESTINATIONS",
        f'[{{"scheme":"http","host":"webhook","port":9000,"addresses":["{address}"]}}]',
    )
    with pytest.raises(ValidationError):
        WebhookWorkerSettings()
