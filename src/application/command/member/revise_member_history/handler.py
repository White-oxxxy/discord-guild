import logging
from dataclasses import dataclass, replace
from typing import override

from src.application.command.member.history.factory import MemberHistoryFactoryV1
from src.application.command.member.observations import MemberObservationFactory
from src.application.command.member.revise_member_history.command import (
    ReviseMemberHistoryCommand,
)
from src.application.command.member.revise_member_history.exception import (
    RevisionConflictException,
)
from src.application.command.member.revise_member_history.validator import (
    MemberRevisionCommandValidator,
)
from src.application.command.observation import ObservationHandler
from src.application.ports.event_bus import EventBus
from src.domain.aggregates.member.base import GuildMemberAggregate
from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.event.base import DomainEvent
from src.domain.event_store.base import (
    MEMBER_HISTORY,
    AggregateType,
    StreamAppend,
    StreamKey,
)
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.factories.member_evidence import MemberEvidenceEventFactory
from src.domain.factories.member_revision import MemberRevisionFactory

logger = logging.getLogger(__name__)


@dataclass(
    slots=True,
    kw_only=True,
)
class ReviseMemberHistoryCommandHandler(ObservationHandler[ReviseMemberHistoryCommand]):
    _event_bus: EventBus
    _observations: MemberObservationFactory
    _validator: MemberRevisionCommandValidator

    @override
    async def handle(self, command: ReviseMemberHistoryCommand) -> None:
        context = self._log_context(logger, command, user_discord_id=command.user_id)

        with context:
            self._validator.validate(command)

            key = StreamKey(
                aggregate_type=AggregateType.GUILD_MEMBER,
                guild_id=command.guild_id,
                entity_id=command.user_id,
            )
            stream = await self._event_store.find_stream(key)

            if stream is None:
                raise RevisionConflictException()

            history = await self._event_store.load(stream)

            if not history:
                raise RevisionConflictException()

            member = GuildMemberAggregate.rehydrate(history)

            if (
                member.id != stream
                or member.key is None
                or member.key.guild_id.value != command.guild_id
                or member.key.user_id.value != command.user_id
            ):
                raise CorruptedStreamException()

            evidence = self._observations.from_command(command)

            if self._validator.already_applied(history, command, evidence):
                context.unchanged = True
                return

            if member.loaded_version.value != command.expected_version:
                raise RevisionConflictException()

            try:
                if command.occurred_at is not None:
                    create = (
                        MemberRevisionFactory.complete_role_endings
                        if command.action == "complete_role_endings"
                        else MemberRevisionFactory.corrections
                    )
                    revisions = create(
                        history,
                        command.fact_id,
                        evidence,
                        occurred_at=command.occurred_at,
                    )

                else:
                    revisions = MemberRevisionFactory.retraction(
                        history, command.fact_id, evidence
                    )

                if not revisions:
                    context.unchanged = True
                    return

                for revision in revisions:
                    member.observe(revision)

            except InvalidFactRevisionException as error:
                raise RevisionConflictException() from error

            withdrawal = None

            if command.action == "retract":
                withdrawal = await self._withdraw_presence(
                    key, member, [*history, *revisions]
                )

            if withdrawal is None:
                saved, entries = await self._save(command.observation_id, member)
            else:
                saved = member.pull_events()
                entries = await self._event_store.save_batch(
                    [
                        StreamAppend(
                            events=saved, expected_version=member.loaded_version
                        ),
                        withdrawal,
                    ],
                    observation_id=command.observation_id,
                )

            journal = [
                entry for entry in entries if entry.sequence_name == MEMBER_HISTORY
            ]

            if not saved or [entry.event.id for entry in journal] != [
                event.id for event in saved
            ]:
                raise CorruptedStreamException()

            publications = MemberHistoryFactoryV1.from_entries(journal, history)
            await self._event_bus.publish(publications)

    async def _withdraw_presence(
        self,
        key: StreamKey,
        member: GuildMemberAggregate,
        history: list[DomainEvent],
    ) -> StreamAppend | None:
        stream = await self._event_store.find_stream(
            replace(key, aggregate_type=AggregateType.MEMBER_EVIDENCE)
        )

        if stream is None:
            return None

        events = await self._event_store.load(stream)

        if not events:
            return None

        evidence = MemberEvidenceAggregate.rehydrate(events)

        if evidence.id != stream or evidence.key != member.key:
            raise CorruptedStreamException()

        withdrawals = MemberEvidenceEventFactory.invalidations_after_retraction(
            evidence,
            history,
            expected_member_version=member.current_version,
            expected_evidence_version=evidence.loaded_version,
        )

        if not withdrawals:
            return None

        for event in withdrawals:
            evidence.observe(event)

        return StreamAppend(
            events=evidence.pull_events(),
            expected_version=evidence.loaded_version,
        )
