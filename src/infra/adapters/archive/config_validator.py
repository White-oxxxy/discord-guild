import re

from src.infra.adapters.archive.exception import ArchiveConfigurationException
from src.infra.adapters.archive.settings import ArchiveSettings, InventorySettings
from src.infra.adapters.s3.config_validator import valid_bucket


class ArchiveConfigValidator:
    @staticmethod
    def validate(settings: ArchiveSettings) -> None:
        if not valid_bucket(settings.checkpoint_bucket):
            raise ArchiveConfigurationException()

        key = settings.checkpoint_key
        if not re.fullmatch(r"[a-zA-Z0-9._/-]{1,1024}", key):
            raise ArchiveConfigurationException()

        if any(part in ("", ".", "..") for part in key.split("/")):
            raise ArchiveConfigurationException()

        for value in (
            settings.max_checkpoint_bytes,
            settings.max_file_bytes,
            settings.chunk_size,
            settings.timeout_seconds,
        ):
            if type(value) is not int or value < 1:
                raise ArchiveConfigurationException()

        if max(settings.max_checkpoint_bytes, settings.chunk_size) > 1_048_576:
            raise ArchiveConfigurationException()


class InventoryConfigValidator:
    @staticmethod
    def validate(settings: InventorySettings) -> None:
        for value in (
            settings.page_size,
            settings.page_growth_factor,
            settings.staging_retention_seconds,
            settings.block_size,
            settings.max_page_bytes,
            settings.max_receipt_bytes,
            settings.buffer_bytes,
            settings.max_file_bytes,
            settings.timeout_seconds,
        ):
            if type(value) is not int or value < 1:
                raise ArchiveConfigurationException()

        if (
            settings.page_size > 1024
            or settings.page_growth_factor < 2
            or settings.buffer_bytes > 1_048_576
            or settings.max_receipt_bytes > 1_048_576
            or settings.max_page_bytes > 67_108_864
        ):
            raise ArchiveConfigurationException()
