from dataclasses import dataclass, field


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
    pool_pre_ping: bool = True
    hide_parameters: bool = True
    expire_on_commit: bool = False
    password: str | None = field(default=None, repr=False)
