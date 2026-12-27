from dataclasses import dataclass, field


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class S3Settings:
    bucket: str
    endpoint_url: str | None = None
    region: str | None = None
    signature_version: str = "s3v4"
    connect_timeout_seconds: int = 3
    read_timeout_seconds: int = 15
    total_max_attempts: int = 3
    access_key_id: str | None = field(default=None, repr=False)
    secret_access_key: str | None = field(default=None, repr=False)
    session_token: str | None = field(default=None, repr=False)
