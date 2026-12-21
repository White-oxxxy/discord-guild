import logging
from dataclasses import dataclass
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
from src.domain.event.member_evidence import MemberJoinTimeObservedDomainEvent
from src.domain.event_store.base import AggregateType, StreamKey
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.values.member.reconciliation import MemberJoinEvidence

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class RegisterMemberEvidenceHandler(ObservationHandler[ObserveGuildMemberCommand]):
    _observations: MemberObservationFactory
    _validator: MemberCommandValidator

    @override
    async def handle(self, command: ObserveGuildMemberCommand) -> None:
        context = self._log_context(logger, command, user_discord_id=command.user_id)

        with context:
            self._validator.validate(command)

            if command.joined_at is None or command.action == "remove":
                context.unchanged = True
                return

            observation = self._observations.from_command(command)
            evidence = MemberJoinEvidence(
                observation=observation,
                joined_at=command.joined_at,
            )

            key = StreamKey(
                aggregate_type=AggregateType.MEMBER_EVIDENCE,
                guild_id=command.guild_id,
                entity_id=command.user_id,
            )
            stream = await self._event_store.get_or_create_stream(key)
            history = await self._event_store.load(stream)

            if history:
                aggregate = MemberEvidenceAggregate.rehydrate(history)

                if aggregate.id != stream or aggregate.key != observation.key:
                    raise CorruptedStreamException()

            else:
                aggregate = MemberEvidenceAggregate(id=stream)

            event = MemberJoinTimeObservedDomainEvent(
                aggregate_id=stream,
                key=observation.key,
                evidence=evidence,
            )

            try:
                aggregate.observe(event)
            except MemberEvidenceConflictException as err:
                raise ObservationIdentityConflictException() from err

            saved, _ = await self._save(command.observation_id, aggregate)
            context.unchanged = not saved
