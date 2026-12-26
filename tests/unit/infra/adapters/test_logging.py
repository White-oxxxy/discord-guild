import json
import logging
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
import structlog
from structlog.contextvars import bound_contextvars, get_contextvars

from src.domain.aggregates.profile.base import DiscordProfileAggregate
from src.domain.factories.profile import DiscordProfileEventFactory
from src.domain.values.profile.base import DiscordProfile
from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.log.config_validator import LoggingConfigValidator
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.events import event_log_context
from src.infra.adapters.log.exception import LoggingConfigurationException
from src.infra.adapters.log.main import configure_logging
from src.main import main
from tests.factories.history import profile_observation

logger = logging.getLogger(__name__)


@pytest.fixture(autouse=True)
def isolate_logging(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    root = logging.getLogger()
    level = root.level
    logger_class = logging.getLoggerClass()
    config = structlog.get_config() if structlog.is_configured() else None
    monkeypatch.setattr(root, "handlers", [])

    try:
        yield

    finally:
        root.setLevel(level)
        logging.setLoggerClass(logger_class)

        if config is None:
            structlog.reset_defaults()
        else:
            structlog.configure(**config)


@pytest.mark.parametrize("level", ["INFO", "WARNING"])
def test_startup_uses_configured_log_level(
    config_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    level: str,
) -> None:
    config_path.write_text(f'[logging]\nlevel = "{level}"\n')
    monkeypatch.setenv("CONFIG_PATH", str(config_path))

    main()

    output = capsys.readouterr().out

    if level == "WARNING":
        assert not output

        return

    record = json.loads(output)

    assert record["service"] == "guild"
    assert record["level"] == "INFO"
    assert record["log_type"] == "dev"


def test_log_record_includes_only_allowed_attributes(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()
    event_id = uuid4()
    quarantine_id = uuid4()

    with bound_contextvars(trace_id="trace", token="private", partition=1):
        logger.info(
            msg="Событие принято",
            extra={
                "log_type": LogType.ANALYTIC,
                "event_id": event_id,
                "quarantine_id": quarantine_id,
                "partition": 2,
                "payload": "private",
                "password": "private",
                "message_id": {"value": "private"},
            },
        )

    output = capsys.readouterr().out
    record = json.loads(output)

    assert "private" not in output
    assert len(output.splitlines()) == 1
    assert UUID(record["log_id"]).version == 7
    assert datetime.fromisoformat(record["occurred_at"]).utcoffset() == timedelta(0)
    assert record["service"] == "guild"
    assert record["logger_name"] == __name__
    assert record["level"] == "INFO"
    assert record["log_type"] == "analytic"
    assert record["message"] == "Событие принято"
    assert (
        record["attributes"].pop("func_name")
        == test_log_record_includes_only_allowed_attributes.__name__
    )
    assert int(record["attributes"].pop("lineno")) > 0
    assert record["attributes"] == {
        "event_id": str(event_id),
        "quarantine_id": str(quarantine_id),
        "trace_id": "trace",
        "partition": "2",
    }


def test_profile_event_context_excludes_personal_data(
    profile: DiscordProfileAggregate,
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()
    event = DiscordProfileEventFactory.from_observation(
        profile,
        profile_observation(1),
        DiscordProfile(username="private-name", avatar_hash="private-avatar"),
    )
    profile.observe(event)

    with bound_contextvars(operation="outer"):
        with event_log_context(event, operation="save"):
            logger.info(
                msg="Profile recorded",
                extra={
                    "log_type": LogType.DEV,
                    "username": event.profile.username,
                    "avatar_hash": event.profile.avatar_hash,
                },
            )

        assert get_contextvars()["operation"] == "outer"
        assert "event_id" not in get_contextvars()

    output = capsys.readouterr().out
    attributes = json.loads(output)["attributes"]

    assert "private" not in output
    assert attributes["operation"] == "save"
    assert attributes["event_id"] == str(event.id)
    assert attributes["event_name"] == event.type.value
    assert attributes["aggregate_id"] == str(profile.id.value)
    assert attributes["aggregate_version"] == "1"


def test_log_does_not_render_arguments_or_tracebacks(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()

    try:
        raise ValueError("private validation input")

    except ValueError as err:
        logger.exception(
            msg="Invalid event",
            extra={
                "log_type": LogType.DEV,
                "error": str(err),
            },
            stack_info=True,
        )

    record = logger.makeRecord(
        name=__name__,
        level=logging.ERROR,
        fn=__file__,
        lno=1,
        msg="Failed to process %s",
        args=("private content",),
        exc_info=None,
        extra={"log_type": LogType.DEV},
    )
    logger.handle(record)
    output = capsys.readouterr().out
    error, template = map(json.loads, output.splitlines())

    assert "private" not in output
    assert "Traceback" not in output
    assert error["attributes"]["error_type"] == "ValueError"
    assert template["message"] == "Failed to process %s"
    assert error["log_id"] != template["log_id"]


def test_structlog_uses_the_same_format(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging()
    log = structlog.stdlib.get_logger(__name__).bind(log_type=LogType.DEV)
    log.info("Projection updated", aggregate_version=3, text="private")

    record = json.loads(capsys.readouterr().out)

    assert record["log_type"] == "dev"
    assert record["message"] == "Projection updated"
    assert record["attributes"]["aggregate_version"] == "3"
    assert (
        record["attributes"]["func_name"]
        == test_structlog_uses_the_same_format.__name__
    )
    assert int(record["attributes"]["lineno"]) > 0
    assert "private" not in str(record)


def test_unmarked_records_and_unknown_types_are_ignored(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()
    logger.warning(
        msg="Unmarked",
    )
    logger.warning(
        msg="Unknown",
        extra={
            "log_type": "unknown",
        },
    )

    assert not capsys.readouterr().out


def test_configure_logging_is_idempotent(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging()
    configure_logging(LoggingConfig(level="DEBUG"))
    logger.debug(
        msg="Debug enabled",
        extra={
            "log_type": LogType.DEV,
        },
    )

    assert json.loads(capsys.readouterr().out)["level"] == "DEBUG"


@pytest.mark.parametrize("output_format", ["json", "console"])
def test_loggers_ignore_arbitrary_objects(
    output_format: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    class PrivateData:
        def __str__(self) -> str:
            raise AssertionError

        def __repr__(self) -> str:
            raise AssertionError

        def __structlog__(self) -> str:
            raise AssertionError

    configure_logging(LoggingConfig(format=output_format))
    private = PrivateData()
    logger.info(
        msg="Received",
        extra={
            "log_type": LogType.DEV,
            "event_id": private,
            "payload": private,
        },
    )
    log = structlog.stdlib.get_logger(__name__).bind(log_type=LogType.DEV)

    try:
        raise ValueError("private")

    except ValueError:
        log.exception("Rejected", event_id=private, error=private)

    output = capsys.readouterr()

    assert not output.err
    assert len(output.out.splitlines()) == 2
    assert "Received" in output.out
    assert "Rejected" in output.out
    assert "ValueError" in output.out
    assert "private" not in output.out
    assert "event_id" not in output.out


def test_console_format(
    capsys: pytest.CaptureFixture[str],
) -> None:
    configure_logging(LoggingConfig(format="console"))

    with bound_contextvars(request_id="request", token="private"):
        logger.info(
            msg="Projection loaded",
            extra={
                "log_type": LogType.DEV,
            },
        )

    output = capsys.readouterr().out

    assert "Projection loaded" in output
    assert "request_id=request" in output
    assert "private" not in output


@pytest.mark.parametrize(
    ("level", "output_format"),
    [("INFO", "file"), ("verbose", "json")],
)
def test_invalid_logging_config(level: str, output_format: str) -> None:
    settings = LoggingConfig(level=level, format=output_format)

    with pytest.raises(LoggingConfigurationException):
        LoggingConfigValidator.validate(settings)
