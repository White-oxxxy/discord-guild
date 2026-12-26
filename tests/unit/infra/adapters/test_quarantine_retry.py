from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from src.infra.adapters.inbox_outbox.exception.inbox import (
    InboxMessageConflictException,
)
from src.infra.adapters.inbox_outbox.exception.integration import (
    IntegrationEventConversionException,
    IntegrationEventNotRegisteredException,
)
from src.infra.adapters.inbox_outbox.exception.quarantine import (
    QuarantineAdmissionException,
    StaleQuarantineEntryException,
)
from src.infra.adapters.inbox_outbox.quarantine import QuarantineStatus
from src.infra.adapters.message_broker.exception import (
    EventDeserializationException,
    InvalidKafkaHeadersException,
    InvalidKafkaRecordException,
    KafkaTopologyMismatchException,
    SchemaNotFoundException,
    SchemaRegistryRequestException,
    SchemaRegistryUnavailableException,
    UnsupportedKafkaHeadersVersionException,
)
from src.infra.adapters.message_broker.quarantine import QuarantineRetryPolicy
from src.infra.adapters.message_broker.settings import (
    KafkaSettings,
    QuarantineRetrySettings,
)
from src.infra.config_loader import load_config
from src.infra.exception import ConfigError


@pytest.mark.parametrize("path", ["config/config.toml", "config/docker.toml"])
def test_quarantine_settings(path: str) -> None:
    settings = load_config(KafkaSettings, "kafka", path)
    assert settings.quarantine == QuarantineRetrySettings(
        poll_interval_seconds=10,
        max_attempts=5,
        initial_delay_seconds=30,
        max_delay_seconds=300,
    )


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("poll_interval_seconds", 0),
        ("max_attempts", 0),
        ("initial_delay_seconds", 0),
        ("max_delay_seconds", 29),
    ],
)
def test_invalid_quarantine_settings(config_path: Path, name: str, value: int) -> None:
    config_path.write_text(f"""
[kafka]
security_protocol = "PLAINTEXT"
bootstrap_servers = ["localhost:9092"]

[kafka.quarantine]
{name} = {value}
""")

    with pytest.raises(ConfigError, match=f"kafka.quarantine.{name}"):
        load_config(KafkaSettings, "kafka", config_path)


@pytest.mark.parametrize(
    "error",
    [
        IntegrationEventNotRegisteredException(event_name="Collector"),
        SchemaNotFoundException(
            topic="members", event_name="added", http_status_code=404, error_code=40403
        ),
    ],
)
def test_retry_limit_includes_current_attempt(error: Exception) -> None:
    settings = QuarantineRetrySettings(max_attempts=3)
    policy = QuarantineRetryPolicy(_settings=settings)

    assert policy.classify(error, attempts=1) is QuarantineStatus.WAITING
    assert policy.classify(error, attempts=2) is QuarantineStatus.MANUAL
    assert policy.classify(error, attempts=3) is QuarantineStatus.MANUAL

    single = QuarantineRetryPolicy(_settings=QuarantineRetrySettings(max_attempts=1))
    assert single.initial_status(error) is QuarantineStatus.WAITING
    assert single.classify(error, attempts=0) is QuarantineStatus.MANUAL


@pytest.mark.parametrize(
    ("attempts", "seconds"), [(0, 3), (1, 6), (2, 10), (2**62, 10)]
)
def test_retry_delay_is_bounded(attempts: int, seconds: int) -> None:
    settings = QuarantineRetrySettings(initial_delay_seconds=3, max_delay_seconds=10)
    policy = QuarantineRetryPolicy(_settings=settings)

    assert policy.delay(attempts=attempts) == timedelta(seconds=seconds)


@pytest.mark.parametrize(
    "error",
    [
        InvalidKafkaRecordException(),
        IntegrationEventConversionException(event_id=uuid4()),
        InvalidKafkaHeadersException(),
        UnsupportedKafkaHeadersVersionException(),
        InboxMessageConflictException(event_id=uuid4()),
        QuarantineAdmissionException(),
    ],
)
def test_mismatches_require_manual_review(error: Exception) -> None:
    policy = QuarantineRetryPolicy(_settings=QuarantineRetrySettings())

    assert policy.classify(error, attempts=0) is QuarantineStatus.MANUAL


@pytest.mark.parametrize(
    "error",
    [
        SchemaNotFoundException(
            topic="members", event_name="added", http_status_code=404, error_code=40401
        ),
        SchemaNotFoundException(
            topic="members", event_name="added", http_status_code=403, error_code=40403
        ),
        SchemaRegistryRequestException(
            topic="members", event_name="added", http_status_code=403
        ),
        SchemaRegistryUnavailableException(topic="members", event_name="added"),
        EventDeserializationException(topic="members", event_name="added"),
        StaleQuarantineEntryException(),
        KafkaTopologyMismatchException(),
        RuntimeError(),
    ],
)
def test_unexplained_or_infrastructure_errors_do_not_consume_attempts(
    error: Exception,
) -> None:
    policy = QuarantineRetryPolicy(_settings=QuarantineRetrySettings(max_attempts=1))

    assert policy.classify(error, attempts=0) is None
