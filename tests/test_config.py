from datetime import UTC, datetime, timedelta
from itertools import product

import pytest
from pydantic import ValidationError

from app.core.config import (
    MAX_RESERVED_ATTEMPTS,
    MAX_WEBHOOK_BACKOFF,
    OutboxSettings,
    PostgresSettings,
    Settings,
    WebhookSettings,
    WebhookWorkerSettings,
    get_settings,
    webhook_retry_delay,
)
from app.core.retry import exponential_delay


def test_outbox_defaults_and_precedence(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("OUTBOX", raising=False)
    assert Settings().outbox.model_dump() == {
        "max_failures": 20,
        "batch_size": 50,
        "poll_interval": 1.0,
        "base_delay": 1.0,
        "max_delay": 60.0,
    }
    (tmp_path / ".env").write_text(
        "OUTBOX_MAX_FAILURES=1\nOUTBOX_BATCH_SIZE=1\nOUTBOX_BASE_DELAY=1e-6\n"
        "OUTBOX_POLL_INTERVAL=0.25\nOUTBOX_MAX_DELAY=31536000\n",
        encoding="utf-8",
    )
    assert OutboxSettings(_env_file=None).max_failures == 20
    assert Settings().outbox.max_failures == 1
    monkeypatch.setenv("OUTBOX_MAX_FAILURES", "100")
    config = Settings().outbox
    assert (config.max_failures, config.batch_size) == (100, 1)
    assert (config.base_delay, config.poll_interval, config.max_delay) == (1e-6, 0.25, 31_536_000)
    explicit = OutboxSettings(max_failures=3, batch_size=2_147_483_647)
    assert Settings(outbox=explicit).outbox.max_failures == 3
    assert explicit.batch_size == 2_147_483_647


@pytest.mark.parametrize("source", ["environment", "dotenv"])
@pytest.mark.parametrize("value", ['{"max_failures":99}', "sensitive-malformed", ""])
def test_outbox_parent_rejected_before_decode(source, value, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("OUTBOX", raising=False)
    monkeypatch.setenv("OUTBOX_MAX_FAILURES", "10")
    if source == "dotenv":
        (tmp_path / ".env").write_text(f"OuTBox={value}\n", encoding="utf-8")
    else:
        monkeypatch.setenv("OuTBox", value)
    for model in (Settings, OutboxSettings):
        with pytest.raises(ValueError, match="OUTBOX is unsupported") as caught:
            model()
        assert "sensitive" not in str(caught.value)


@pytest.mark.parametrize("field", ["max_failures", "batch_size", "base_delay", "max_delay", "poll_interval"])
def test_outbox_invalid_values(field, monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("OUTBOX", raising=False)
    invalid: list[object] = [
        None,
        True,
        False,
        [],
        0,
        -1,
        float("nan"),
        float("inf"),
        "",
        "-1",
        "nan",
        "-inf",
        "0",
        "1_0",
    ]
    if field in {"max_failures", "batch_size"}:
        invalid.extend([1.0, 1.5, "1.5", "1.0", "1e1", "+1", "１２", 101 if field == "max_failures" else 2_147_483_648])
    else:
        invalid.extend([0.0000009, 31_536_001, "1e309"])
    for value in invalid:
        with pytest.raises(ValidationError, match=field):
            OutboxSettings.model_validate({field: value})
    key = f"OUTBOX_{field.upper()}"
    (tmp_path / ".env").write_text(f"{key}=\n", encoding="utf-8")
    with pytest.raises(ValidationError, match=field):
        Settings()
    monkeypatch.setenv(key, "sensitive-input")
    with pytest.raises(ValidationError, match=field) as caught:
        Settings()
    assert "sensitive-input" not in str(caught.value)


def test_outbox_scheduling_bounds(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("OUTBOX", raising=False)
    now = datetime(2026, 1, 1, tzinfo=UTC)
    for base, cap in product((1e-6, 1.0, 31_536_000.0), (1e-6, 60.0, 31_536_000.0)):
        config = OutboxSettings(base_delay=base, max_delay=cap, max_failures=100, poll_interval=base)
        for k in range(1, config.max_failures):
            seconds = exponential_delay(k, config.base_delay, config.max_delay)
            assert seconds == min(base * 2 ** (k - 1), cap)
            assert now < now + timedelta(seconds=seconds) <= now + timedelta(days=365)
    defaults = OutboxSettings()
    assert sum(exponential_delay(k, defaults.base_delay, defaults.max_delay) for k in range(1, 20)) == 843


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
