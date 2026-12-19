import logging
import sys

import structlog
from structlog.processors import CallsiteParameter, CallsiteParameterAdder

from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.log.processors import (
    LOG_FIELDS,
    format_log,
    get_render_processors,
    is_service_log,
)


def configure_logging(config: LoggingConfig | None = None) -> None:
    if config is None:
        config = LoggingConfig()

    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
    )
    formatter = structlog.stdlib.ProcessorFormatter(
        use_get_message=False,
        foreign_pre_chain=[
            structlog.stdlib.ExtraAdder(allow=LOG_FIELDS),
        ],
        processors=[
            structlog.contextvars.merge_contextvars,
            CallsiteParameterAdder(
                (
                    CallsiteParameter.FUNC_NAME,
                    CallsiteParameter.LINENO,
                ),
            ),
            format_log,
            *get_render_processors(config),
        ],
    )
    handler = logging.StreamHandler(sys.stdout)
    handler.addFilter(is_service_log)
    handler.setFormatter(formatter)

    logging.basicConfig(
        level=config.level,
        handlers=[handler],
        force=True,
    )
