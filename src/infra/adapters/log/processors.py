import logging
import sys
from datetime import UTC, datetime
from uuid import UUID

import structlog
from structlog.typing import EventDict, Processor, WrappedLogger

from src.domain.uuid7 import uuid7_native
from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.log.constants import LogType

LOG_ATTRIBUTES = frozenset(
    {
        "trace_id",
        "span_id",
        "request_id",
        "event_id",
        "event_name",
        "aggregate_id",
        "aggregate_type",
        "aggregate_version",
        "message_id",
        "topic",
        "partition",
        "offset",
        "operation",
        "subscription",
        "handler_name",
        "outcome",
        "observation_id",
        "index",
        "document_id",
        "guild_discord_id",
        "channel_discord_id",
        "message_discord_id",
        "stage_instance_discord_id",
        "user_discord_id",
        "file_id",
        "error_type",
        "processing_error_type",
        "source_event_id",
        "trigger_event_id",
        "quarantine_id",
        "attempt",
        "error_code",
        "http_status_code",
        "duration_ms",
        "batch_size",
    }
)
LOG_FIELDS = LOG_ATTRIBUTES | {"log_type"}


def is_service_log(record: logging.LogRecord) -> bool:
    if (
        type(record.msg) is dict
        and hasattr(record, "_logger")
        and hasattr(record, "_name")
    ):
        message = record.msg.get("event")
        log_type = record.msg.get("log_type")
    else:
        message = record.msg
        log_type = getattr(record, "log_type", None)

    return (
        type(message) is str
        and type(log_type) in (str, LogType)
        and log_type in (LogType.DEV, LogType.ANALYTIC)
    )


def format_log(
    logger: WrappedLogger,
    method_name: str,
    event_dict: EventDict,
) -> EventDict:
    record: logging.LogRecord = event_dict["_record"]
    attributes = {
        key: str(value)
        for key, value in event_dict.items()
        if key in LOG_ATTRIBUTES and type(value) in (str, int, float, UUID)
    }
    attributes["func_name"] = event_dict["func_name"] or ""
    attributes["lineno"] = str(event_dict["lineno"])
    exc_info = event_dict.get("exc_info")

    if exc_info is True:
        exc_info = sys.exception()

    if isinstance(exc_info, BaseException):
        attributes["error_type"] = type(exc_info).__name__
    elif isinstance(exc_info, tuple) and len(exc_info) == 3 and exc_info[1] is not None:
        attributes["error_type"] = type(exc_info[1]).__name__

    return {
        "log_id": str(uuid7_native()),
        "occurred_at": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
        "service": "guild",
        "logger_name": record.name,
        "level": record.levelname,
        "log_type": event_dict["log_type"],
        "message": event_dict["event"],
        "attributes": attributes,
    }


def format_console_log(
    logger: WrappedLogger,
    method_name: str,
    event_dict: EventDict,
) -> EventDict:
    return {
        "timestamp": event_dict["occurred_at"],
        "level": event_dict["level"].lower(),
        "logger": event_dict["logger_name"],
        "event": event_dict["message"],
        "log_type": str(event_dict["log_type"]),
        **event_dict["attributes"],
    }


def get_render_processors(config: LoggingConfig) -> list[Processor]:
    if config.format == "console":
        return [
            format_console_log,
            structlog.dev.ConsoleRenderer(colors=sys.stdout.isatty()),
        ]

    return [
        structlog.processors.JSONRenderer(
            ensure_ascii=False,
            default=None,
        ),
    ]
