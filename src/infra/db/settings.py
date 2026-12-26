from dataclasses import dataclass, field


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class TransactionRetrySettings:
    max_attempts: int = 4
    initial_delay_ms: int = 25
    max_delay_ms: int = 200


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class CockroachSettings:
    host: str
    database: str
    user: str
    port: int = 26257
    pool_size: int = 4
    max_overflow: int = 0
    pool_timeout_seconds: int = 2
    connect_timeout_seconds: int = 5
    command_timeout_seconds: int | None = 10
    pool_pre_ping: bool = True
    hide_parameters: bool = True
    expire_on_commit: bool = False
    read_isolation_level: str = "SERIALIZABLE"
    inbox_page_isolation_level: str = "READ COMMITTED"
    retry: TransactionRetrySettings = field(default_factory=TransactionRetrySettings)
    password: str | None = field(default=None, repr=False)
