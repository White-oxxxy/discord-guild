from datetime import UTC, datetime

from src.infra.adapters.archive.config_validator import ArchiveConfigValidator
from src.infra.adapters.archive.inventory.planning.exception import (
    InventoryPlanRejectedException,
)
from src.infra.adapters.archive.inventory.planning.models import InventoryBinding
from src.infra.adapters.archive.inventory.validator import valid_digest, valid_origin
from src.infra.adapters.archive.settings import ArchiveSettings
from src.infra.adapters.s3.config_validator import valid_bucket


class InventoryBindingValidator:
    @staticmethod
    def validate(binding: InventoryBinding, settings: ArchiveSettings) -> None:
        target = binding.target
        previous = binding.previous

        if (
            not binding.environment.strip()
            or not binding.release.strip()
            or not binding.schema_version.strip()
            or not valid_digest(binding.schema_digest)
            or not valid_origin(binding.origin)
            or not binding.archive_id.int
            or binding.expires_at.utcoffset() is None
            or binding.expires_at <= datetime.now(UTC)
        ):
            raise InventoryPlanRejectedException(reason="invalid or expired binding")

        ArchiveConfigValidator.validate(settings)

        if (
            not target.owner.strip()
            or not valid_bucket(target.bucket)
            or target.bucket == target.checkpoint_bucket
            or target.checkpoint_bucket != settings.checkpoint_bucket
            or target.checkpoint_key != settings.checkpoint_key
            or target.checkpoint_key != f"archives/{binding.archive_id}/latest.json"
        ):
            raise InventoryPlanRejectedException(reason="target location")

        if previous is None:
            if binding.active_release is not None:
                raise InventoryPlanRejectedException(reason="already active")

            return

        location = previous.location
        ArchiveConfigValidator.validate(
            ArchiveSettings(
                checkpoint_bucket=location.checkpoint_bucket,
                checkpoint_key=location.checkpoint_key,
            )
        )

        if (
            not binding.active_release
            or not binding.active_release.strip()
            or not valid_bucket(location.bucket)
            or location.endpoint != target.endpoint
            or not location.owner.strip()
            or not previous.generation.int
            or not valid_digest(previous.digest)
            or not previous.etag.strip()
        ):
            raise InventoryPlanRejectedException(reason="previous release")

        for version in (
            previous.version_id,
            previous.heads.version_id,
            previous.blocks.version_id,
        ):
            if not version.strip() or version.strip() == "null":
                raise InventoryPlanRejectedException(reason="missing object version")

        for part in (previous.heads, previous.blocks):
            if (
                not valid_digest(part.digest)
                or not 0 <= part.size <= settings.max_file_bytes
            ):
                raise InventoryPlanRejectedException(reason="previous file")
