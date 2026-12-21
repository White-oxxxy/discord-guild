import logging
from dataclasses import dataclass, replace
from uuid import UUID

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
from src.domain.event_store.base import AggregateType, EventStore, StreamKey
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.values.member.base import MemberKey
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
        stream = await self._event_store.find_stream(self._key(command))

        if stream is None:
            return None

        history = await self._event_store.load(stream)

        if not history:
            return None

        review = MemberReconciliationAggregate.rehydrate(history)

        if (
            review.id != stream
            or review.decision_id != command.decision_id
            or review.key is None
            or review.key.guild_id.value != command.guild_id
        ):
            raise CorruptedStreamException()

        if review.key.user_id.value != command.user_id:
            raise MemberReviewConflictException()

        return review

    async def _check_sources(
        self,
        command: T,
        proposal: MemberRevisionProposal,
        identities: frozenset[UUID],
    ) -> MemberKey:
        history, target, stream = await self._load_sources(command, proposal)
        self._validator.validate_sources(target, history, stream, identities)

        return target.observation.key

    async def _load_sources(
        self,
        command: T,
        proposal: MemberRevisionProposal,
    ) -> tuple[
        list[DomainEvent], GuildMemberFactDomainEvent, MemberEvidenceAggregate | None
    ]:
        key = StreamKey(
            aggregate_type=AggregateType.GUILD_MEMBER,
            guild_id=command.guild_id,
            entity_id=command.user_id,
        )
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

    async def _save(self, review: MemberReconciliationAggregate) -> None:
        entries = await self._event_store.save(
            review.pull_events(), expected_version=review.loaded_version
        )

        if entries:
            raise CorruptedStreamException()
