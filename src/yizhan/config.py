from functools import lru_cache
from ipaddress import IPv4Network, IPv6Network, ip_network
from typing import Annotated

from pydantic import field_validator
from pydantic_settings import BaseSettings, NoDecode

Network = IPv4Network | IPv6Network


class Settings(BaseSettings):
    """All runtime configuration, read once from environment variables (contracts section 1)."""

    database_url: str
    kafka_bootstrap_servers: str
    redis_url: str

    allow_insecure_endpoints: bool = False
    delivery_timeout_seconds: float = 10
    retry_schedule_seconds: Annotated[tuple[int, ...], NoDecode] = (
        10, 60, 300, 1800, 7200, 21600, 43200,
    )  # fmt: skip
    retry_jitter: float = 0.2

    worker_batch_size: int = 50
    worker_concurrency: int = 20
    scheduler_interval_seconds: float = 1
    scheduler_batch_size: int = 100

    rate_limit_messages_per_minute: int = 600
    rate_limit_signups_per_hour: int = 5
    max_payload_bytes: int = 262144
    # Our own reverse proxies: only they may say who the client is (contracts section 11).
    trusted_proxy_cidrs: Annotated[tuple[Network, ...], NoDecode] = ()

    @field_validator("retry_schedule_seconds", mode="before")
    @classmethod
    def _parse_schedule(cls, value: object) -> object:
        if isinstance(value, str):
            return tuple(int(part) for part in value.split(",") if part.strip())
        return value

    @field_validator("trusted_proxy_cidrs", mode="before")
    @classmethod
    def _parse_networks(cls, value: object) -> object:
        if isinstance(value, str):
            return tuple(ip_network(part.strip()) for part in value.split(",") if part.strip())
        return value

    @property
    def max_attempts(self) -> int:
        return len(self.retry_schedule_seconds) + 1


@lru_cache
def get_settings() -> Settings:
    return Settings()  # type: ignore[call-arg]  # required fields come from the environment
