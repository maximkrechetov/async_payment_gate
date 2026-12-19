import json
import re
from functools import lru_cache
from ipaddress import ip_address, ip_network
from math import frexp, isfinite, ldexp
from typing import Annotated, Literal, Self
from urllib.parse import quote, quote_plus

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, EnvSettingsSource, NoDecode, PydanticBaseSettingsSource, SettingsConfigDict

MAX_WEBHOOK_BACKOFF = 31_536_000
MAX_RESERVED_ATTEMPTS = 2_147_483_647
WEBHOOK_OWNERSHIP_MARGIN = 5.0


def _config(prefix: str = "") -> SettingsConfigDict:
    return SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_prefix=prefix,
        extra="ignore",
    )


class PostgresSettings(BaseSettings):
    model_config = _config("POSTGRES_")

    host: str = "localhost"
    port: int = 5432
    user: str = "app"
    password: str = "app"
    db: str = "payments"
    echo: bool = False
    pool_size: int = 10
    max_overflow: int = 20

    @property
    def dsn(self) -> str:
        return (
            f"postgresql+asyncpg://{quote_plus(self.user)}:{quote_plus(self.password)}"
            f"@{self.host}:{self.port}/{self.db}"
        )


class RabbitSettings(BaseSettings):
    model_config = _config("RABBITMQ_")

    host: str = "localhost"
    port: int = 5672
    user: str = "app"
    password: str = "app"
    vhost: str = "/"

    @property
    def url(self) -> str:
        return (
            f"amqp://{quote_plus(self.user)}:{quote_plus(self.password)}"
            f"@{self.host}:{self.port}/{quote(self.vhost, safe='')}"
        )


class _OutboxSourceGuard(BaseSettings):
    model_config = SettingsConfigDict(hide_input_in_errors=True)

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # A parent JSON object would become constructor kwargs overriding OUTBOX_*.
        # Inspect both source mappings before Pydantic attempts JSON decoding.
        for source in (env_settings, dotenv_settings):
            if isinstance(source, EnvSettingsSource) and any(key.lower() == "outbox" for key in source.env_vars):
                raise ValueError("OUTBOX is unsupported. Use individual OUTBOX_* fields")
        return init_settings, env_settings, dotenv_settings, file_secret_settings


OutboxSeconds = Annotated[float, Field(ge=0.000001, le=31_536_000, allow_inf_nan=False)]


class OutboxSettings(_OutboxSourceGuard):
    model_config = SettingsConfigDict(**_config("OUTBOX_"), frozen=True)

    max_failures: int = Field(default=20, ge=1, le=100)
    batch_size: int = Field(default=50, ge=1, le=2_147_483_647)
    poll_interval: OutboxSeconds = 1.0
    base_delay: OutboxSeconds = 1.0
    max_delay: OutboxSeconds = 60.0

    @field_validator("max_failures", "batch_size", mode="before")
    @classmethod
    def validate_integer(cls, value: object) -> object:
        if type(value) is int or (isinstance(value, str) and value.isascii() and value.isdecimal()):
            return value
        raise ValueError("expected an integer or ASCII digits")

    @field_validator("poll_interval", "base_delay", "max_delay", mode="before")
    @classmethod
    def validate_seconds(cls, value: object) -> object:
        if type(value) in (int, float):
            return value
        if isinstance(value, str) and re.fullmatch(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", value):
            return value
        raise ValueError("expected decimal seconds")


class RetrySettings(BaseSettings):
    model_config = _config("RETRY_")

    max_attempts: int = 3
    base_delay: float = 2.0


class GatewaySettings(BaseSettings):
    model_config = _config("GATEWAY_")

    min_delay: float = 2.0
    max_delay: float = 5.0
    failure_rate: float = 0.1


class WebhookSettings(BaseSettings):
    model_config = _config("WEBHOOK_")

    timeout: float = 5.0
    max_attempts: int = 3
    base_delay: float = 1.0
    secret: str = "webhook-signing-secret"

    def validate_retry_policy(self) -> None:
        if not 1 <= self.max_attempts <= MAX_RESERVED_ATTEMPTS:
            raise ValueError("Webhook max attempts must be a positive PostgreSQL integer")
        if not isfinite(self.base_delay) or self.base_delay < 0:
            raise ValueError("Webhook base delay must be finite and nonnegative")
        if self.max_attempts > 1:
            webhook_retry_delay(self.base_delay, self.max_attempts - 1)


def webhook_retry_delay(base_delay: float, attempt: int) -> float:
    """Return the delay after an attempt, rejecting excessive schedules before scaling."""
    if attempt < 1 or not isfinite(base_delay) or base_delay < 0:
        raise ValueError("Invalid webhook attempt or base delay")
    if base_delay == 0:
        return 0.0
    exponent = attempt - 1
    if frexp(base_delay)[1] + exponent > frexp(MAX_WEBHOOK_BACKOFF)[1]:
        raise ValueError("Webhook backoff must not exceed 365 days")
    delay = ldexp(base_delay, exponent)
    if delay > MAX_WEBHOOK_BACKOFF:
        raise ValueError("Webhook backoff must not exceed 365 days")
    return delay


class ExtraPort(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)
    scheme: Literal["http", "https"]
    port: int = Field(ge=1, le=65535)

    @model_validator(mode="after")
    def reject_default(self) -> Self:
        if self.port == (80 if self.scheme == "http" else 443):
            raise ValueError("redundant_port")
        return self


_DEMO_NETWORKS = tuple(ip_network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7"))


class DevDestination(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", strict=True)
    scheme: Literal["http"]
    host: Literal["webhook", "127.0.0.1", "::1"]
    port: int = Field(ge=9000, le=9000)
    addresses: tuple[str, ...] = Field(min_length=1)

    @field_validator("addresses", mode="before")
    @classmethod
    def freeze_addresses(cls, value: object) -> object:
        return tuple(value) if isinstance(value, list) else value

    @model_validator(mode="after")
    def validate_pins(self) -> Self:
        if self.host != "webhook":
            if self.addresses != (self.host,):
                raise ValueError("invalid_loopback_pin")
            return self
        if len(set(self.addresses)) != len(self.addresses):
            raise ValueError("duplicate_pin")
        for item in self.addresses:
            addr = ip_address(item)
            if "%" in item or str(addr) != item or not any(addr in network for network in _DEMO_NETWORKS):
                raise ValueError("invalid_demo_pin")
        return self


def _unique_keys(items: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("duplicate_key")
    return result


class WebhookWorkerSettings(BaseSettings):
    model_config = SettingsConfigDict(**_config("WEBHOOK_WORKER_"), hide_input_in_errors=True, frozen=True)

    extra_ports: Annotated[tuple[ExtraPort, ...], NoDecode] = ()
    dev_destinations: Annotated[tuple[DevDestination, ...], NoDecode] = ()

    @field_validator("extra_ports", "dev_destinations", mode="before")
    @classmethod
    def parse_rules(cls, value: object) -> object:
        if isinstance(value, str):
            value = json.loads(value, object_pairs_hook=_unique_keys)
        if not isinstance(value, (list, tuple)):
            raise ValueError("invalid_policy")
        return value

    @model_validator(mode="after")
    def unique_rules(self) -> Self:
        if len(set(self.extra_ports)) != len(self.extra_ports) or len({d.host for d in self.dev_destinations}) != len(
            self.dev_destinations
        ):
            raise ValueError("duplicate_rule")
        return self

    poll_interval: float = Field(default=1.0, gt=0, allow_inf_nan=False)
    concurrency: int = Field(default=5, ge=1)
    attempt_deadline: float = Field(default=10.0, gt=0, le=31_536_000, allow_inf_nan=False)
    lease_duration: float = Field(default=30.0, gt=0, le=31_536_000, allow_inf_nan=False)

    def validate_compatibility(self, postgres: PostgresSettings, webhook: WebhookSettings) -> None:
        if self.concurrency > postgres.pool_size:
            raise ValueError("Webhook worker concurrency must not exceed the configured PostgreSQL pool size")
        if not isfinite(webhook.timeout) or not 0 < webhook.timeout <= self.attempt_deadline:
            raise ValueError("Webhook operation timeout must be positive and no longer than the attempt deadline")
        if self.lease_duration <= self.attempt_deadline + WEBHOOK_OWNERSHIP_MARGIN:
            raise ValueError("Webhook lease must exceed the attempt deadline plus the ownership margin")


class Settings(_OutboxSourceGuard):
    model_config = _config()

    app_name: str = "payment-processing-service"
    debug: bool = False
    api_prefix: str = "/api/v1"
    api_key: str = "super-secret-key"

    postgres: PostgresSettings = Field(default_factory=PostgresSettings)
    rabbitmq: RabbitSettings = Field(default_factory=RabbitSettings)
    outbox: OutboxSettings = Field(default_factory=OutboxSettings)
    retry: RetrySettings = Field(default_factory=RetrySettings)
    gateway: GatewaySettings = Field(default_factory=GatewaySettings)
    webhook: WebhookSettings = Field(default_factory=WebhookSettings)


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
