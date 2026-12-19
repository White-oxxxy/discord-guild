from dataclasses import fields, replace
from datetime import datetime
from typing import TYPE_CHECKING

from src.domain.event.profile import DiscordProfileDomainEvent
from src.domain.values.profile.base import UNSET, DiscordProfile, MemberProfile

if TYPE_CHECKING:
    from src.domain.aggregates.profile.base import DiscordProfileAggregate


class ProfileUpdatePolicy:
    @staticmethod
    def merge[Profile: (DiscordProfile, MemberProfile)](
        current: Profile | None,
        update: Profile,
        versions: dict[str, datetime],
        effective_at: datetime,
    ) -> tuple[Profile, dict[str, datetime]]:
        values: dict[str, str | bool | None] = {}
        updated_at = versions.copy()

        for field in fields(update):
            incoming = getattr(update, field.name)
            previous = versions.get(field.name)

            if incoming is UNSET or (previous is not None and effective_at < previous):
                continue

            values[field.name] = incoming
            updated_at[field.name] = effective_at

        profile = update if current is None else replace(current, **values)

        return profile, updated_at


class ProfileObservationPolicy:
    @staticmethod
    def accepts(
        aggregate: DiscordProfileAggregate,
        event: DiscordProfileDomainEvent,
    ) -> bool:
        last = aggregate.last_observation

        return last is None or last.observation_id != event.observation.observation_id
