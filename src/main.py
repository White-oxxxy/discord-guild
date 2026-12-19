import logging

from src.infra.adapters.log.config import LoggingConfig
from src.infra.adapters.log.constants import LogType
from src.infra.adapters.log.main import configure_logging
from src.infra.config_loader import load_config

logger = logging.getLogger(__name__)


def main() -> None:
    configure_logging(load_config(LoggingConfig, "logging"))

    logger.info(
        msg="Guild logging configured",
        extra={
            "log_type": LogType.DEV,
        },
    )


if __name__ == "__main__":
    main()
