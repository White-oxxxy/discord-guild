from dataclasses import dataclass, field
from typing import Literal

from discord_python_common.kafka import KafkaTopologyConfig


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaSecuritySettings:
    security_protocol: Literal["PLAINTEXT", "SASL_SSL"]
    sasl_mechanism: Literal["SCRAM-SHA-512"] | None = None
    ssl_ca_location: str | None = None
    sasl_username: str | None = field(default=None, repr=False)
    sasl_password: str | None = field(default=None, repr=False)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class QuarantineRetrySettings:
    poll_interval_seconds: int = 10
    max_attempts: int = 5
    initial_delay_seconds: int = 30
    max_delay_seconds: int = 300


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class KafkaSettings(KafkaSecuritySettings):
    bootstrap_servers: tuple[str, ...]
    topology: KafkaTopologyConfig | None = None
    metadata_refresh_ms: int = 10000
    metadata_timeout_ms: int = 10000
    assignment_max_attempts: int = 3
    client_id: str = "discord-guild"
    group_id: str = "discord-guild-directory-v1"
    idle_interval_ms: int = 500
    error_interval_ms: int = 1000
    partitioner: str = "consistent_random"
    enable_idempotence: bool = True
    acks: Literal[0, 1, -1, "all"] = "all"
    quarantine: QuarantineRetrySettings = field(default_factory=QuarantineRetrySettings)


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class SchemaRegistrySettings:
    url: str
    auto_register: bool = False
    basic_auth_user_info: str | None = field(default=None, repr=False)
    ssl_ca_location: str | None = None
    ssl_certificate_location: str | None = None
    ssl_key_location: str | None = field(default=None, repr=False)
