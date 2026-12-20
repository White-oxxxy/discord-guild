from typing import TYPE_CHECKING

from src.domain.validators.discord_id import is_snowflake
from src.domain.validators.values import non_blank, require_utc, require_uuid
from src.domain.values.member.base import Delivery, Source
from src.domain.values.profile.exception import (
    InvalidProfileFieldsException,
    InvalidProfileObservationException,
)
from src.domain.values.user import UserDiscordIdValue

if TYPE_CHECKING:
    from src.domain.values.profile.base import (
        DiscordProfile,
        MemberProfile,
        ProfileObservation,
    )


class ProfileValueValidator:
    @staticmethod
    def validate_profile_observation(observation: ProfileObservation) -> None:
        if not isinstance(observation.user_id, UserDiscordIdValue) or not is_snowflake(
            observation.user_id.value
        ):
            raise InvalidProfileObservationException()

        if not isinstance(observation.source, Source) or not isinstance(
            observation.delivery,
            Delivery,
        ):
            raise InvalidProfileObservationException()

        require_uuid(observation.observation_id)
        require_utc(observation.observed_at)

    @staticmethod
    def validate_discord_profile(profile: DiscordProfile) -> None:
        from src.domain.values.profile.base import UNSET

        if profile.username is not UNSET and not non_blank(profile.username):
            raise InvalidProfileFieldsException()

        if profile.is_bot is not UNSET and not isinstance(profile.is_bot, bool):
            raise InvalidProfileFieldsException()

        ProfileValueValidator._validate_optional_fields(
            profile.global_name,
            profile.avatar_hash,
            profile.banner_hash,
            required=profile.username is UNSET and profile.is_bot is UNSET,
        )

    @staticmethod
    def validate_member_profile(profile: MemberProfile) -> None:
        ProfileValueValidator._validate_optional_fields(
            profile.nickname,
            profile.avatar_hash,
            profile.banner_hash,
            required=True,
        )

    @staticmethod
    def _validate_optional_fields(*values: object, required: bool) -> None:
        from src.domain.values.profile.base import UNSET

        if required and all(value is UNSET for value in values):
            raise InvalidProfileFieldsException()

        for value in values:
            if value is not UNSET and value is not None and not non_blank(value):
                raise InvalidProfileFieldsException()
