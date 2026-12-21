import logging
from dataclasses import dataclass, replace

from src.application.command.base import BaseCommandHandler
from src.application.command.member.review.exception import (
    MemberReviewConflictException,
)
from src.application.command.member.review.validator import (
    MemberReviewCommand,
    MemberReviewCommandValidator,
)
from src.application.handler_log import HandlerLogContext
from src.domain.aggregates.member_evidence.base import MemberEvidenceAggregate
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.event.base import DomainEvent
from src.domain.event.member import GuildMemberFactDomainEvent
from src.domain.event.member_reconciliation import MemberReconciliationOpenedDomainEvent
from src.domain.event_store.base import (
    AggregateType,
    EventStore,
    StreamAppend,
    StreamKey,
)
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.values.aggregate import AggregateVersion
from src.domain.values.member.reconciliation import MemberRevisionProposal


@dataclass(
    slots=True,
    kw_only=True,
)
class MemberReviewHandler[T: MemberReviewCommand](BaseCommandHandler[T]):
    _event_store: EventStore
    _validator: MemberReviewCommandValidator

    def _log_context(self, logger: logging.Logger, command: T) -> HandlerLogContext:
        return HandlerLogContext(
            logger=logger,
            handler_name=type(self).__name__,
            operation="command.handle",
            decision_id=command.decision_id,
            guild_discord_id=command.guild_id,
            user_discord_id=command.user_id,
        )

    @staticmethod
    def _key(command: T) -> StreamKey:
        return StreamKey(
            aggregate_type=AggregateType.MEMBER_RECONCILIATION,
            guild_id=command.guild_id,
            entity_id=str(command.decision_id),
        )

    async def _load(self, command: T) -> MemberReconciliationAggregate | None:
        history = await self._load_review_history(command)

        return MemberReconciliationAggregate.rehydrate(history) if history else None

    async def _load_review_history(self, command: T) -> list[DomainEvent]:
        stream = await self._event_store.find_stream(self._key(command))

        if stream is None:
            return []

        history = await self._event_store.load(stream)

        if not history:
            return []

        opened = history[0]

        if (
            not isinstance(opened, MemberReconciliationOpenedDomainEvent)
            or opened.aggregate_id != stream
            or opened.decision_id != command.decision_id
            or opened.key.guild_id.value != command.guild_id
        ):
            raise CorruptedStreamException()

        if opened.key.user_id.value != command.user_id:
            raise MemberReviewConflictException()

        return history

    @staticmethod
    def _member_key(command: T) -> StreamKey:
        return StreamKey(
            aggregate_type=AggregateType.GUILD_MEMBER,
            guild_id=command.guild_id,
            entity_id=command.user_id,
        )

    def _source_versions(
        self,
        command: T,
        history: list[DomainEvent],
        stream: MemberEvidenceAggregate | None,
    ) -> dict[StreamKey, AggregateVersion]:
        member = self._member_key(command)
        evidence = replace(member, aggregate_type=AggregateType.MEMBER_EVIDENCE)

        return {
            member: AggregateVersion(len(history)),
            evidence: stream.current_version
            if stream is not None
            else AggregateVersion.initial(),
        }

    async def _load_sources(
        self,
        command: T,
        proposal: MemberRevisionProposal,
    ) -> tuple[
        list[DomainEvent], GuildMemberFactDomainEvent, MemberEvidenceAggregate | None
    ]:
        key = self._member_key(command)
        member = await self._event_store.find_stream(key)

        if member is None:
            raise MemberReviewConflictException()

        evidence = await self._event_store.find_stream(
            replace(key, aggregate_type=AggregateType.MEMBER_EVIDENCE)
        )
        histories = await self._event_store.load_many(
            [member, evidence] if evidence is not None else [member]
        )

        history = histories[member]
        target = self._validator.validate_target(command, proposal, history)

        if target.aggregate_id != member:
            raise CorruptedStreamException()

        stream = None

        if evidence is not None and histories[evidence]:
            stream = MemberEvidenceAggregate.rehydrate(histories[evidence])

            if stream.id != evidence or stream.key != target.observation.key:
                raise CorruptedStreamException()

        return history, target, stream

    async def _save(
        self,
        review: MemberReconciliationAggregate,
        versions: dict[StreamKey, AggregateVersion],
    ) -> None:
        append = StreamAppend(
            events=review.pull_events(), expected_version=review.loaded_version
        )
        entries = await self._event_store.save_batch(
            [append], expected_versions=versions
        )

        if entries:
            raise CorruptedStreamException()
