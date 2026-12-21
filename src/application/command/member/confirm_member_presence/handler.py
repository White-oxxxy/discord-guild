import logging
from dataclasses import dataclass, replace
from typing import override

from src.application.command.member.observations import MemberObservationFactory
from src.application.command.member.observe_guild_member.command import (
    ObserveGuildMemberCommand,
)
from src.application.command.member.observe_guild_member.exception import (
    ObservationIdentityConflictException,
)
from src.application.command.member.validator import MemberCommandValidator
from src.application.command.observation import ObservationHandler
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.aggregates.member_evidence.exception import (
    MemberEvidenceConflictException,
)
from src.domain.event.member import GuildMemberFactDomainEvent
from src.domain.event_store.base import AggregateType, StreamKey
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.factories.member_evidence import MemberEvidenceEventFactory
from src.domain.values.member.reconciliation import MemberJoinEvidence

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class ConfirmMemberPresenceHandler(ObservationHandler[ObserveGuildMemberCommand]):
    _observations: MemberObservationFactory
    _validator: MemberCommandValidator

    @override
    async def handle(self, command: ObserveGuildMemberCommand) -> None:
        context = self._log_context(logger, command, user_discord_id=command.user_id)

        with context:
            self._validator.validate(command)
            context.unchanged = True

            if command.joined_at is None or command.action == "remove":
                return

            key = StreamKey(
                aggregate_type=AggregateType.MEMBER_EVIDENCE,
                guild_id=command.guild_id,
                entity_id=command.user_id,
            )
            stream = await self._event_store.find_stream(key)

            if stream is None or await self._event_store.has_observation(
                stream, command.observation_id
            ):
                return

            member = await self._event_store.find_stream(
                replace(key, aggregate_type=AggregateType.GUILD_MEMBER)
            )

            if member is None or not await self._event_store.has_observation(
                member, command.observation_id
            ):
                return

            histories = await self._event_store.load_many([member, stream])
            history = histories[member]
            observation = self._observations.from_command(command)
            periods = {
                fact.membership_id
                for fact in history
                if isinstance(fact, GuildMemberFactDomainEvent)
                and fact.observation == observation
            }

            if len(periods) != 1 or not histories[stream]:
                return

            aggregate = MemberEvidenceAggregate.rehydrate(histories[stream])

            if aggregate.id != stream or aggregate.key != observation.key:
                raise CorruptedStreamException()

            event = MemberEvidenceEventFactory.presence(
                aggregate,
                history,
                membership_id=periods.pop(),
                evidence=MemberJoinEvidence(
                    observation=observation,
                    joined_at=command.joined_at,
                ),
            )

            if event is None:
                return

            try:
                aggregate.observe(event)
            except MemberEvidenceConflictException as err:
                raise ObservationIdentityConflictException() from err

            saved, _ = await self._save(command.observation_id, aggregate)
            context.unchanged = not saved
