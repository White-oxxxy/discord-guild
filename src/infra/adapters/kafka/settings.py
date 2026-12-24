from dataclasses import dataclass, field
from typing import Literal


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
