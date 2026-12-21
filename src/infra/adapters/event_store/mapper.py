from collections.abc import Iterable
from dataclasses import dataclass
from uuid import UUID

from src.domain.aggregates.member.exception import InvalidFactRevisionException
from src.domain.aggregates.member_reconciliation.base import (
    MemberReconciliationAggregate,
)
from src.domain.aggregates.member_reconciliation.exception import (
    MemberReconciliationAggregateException,
)
from src.domain.event.base import DomainEvent
from src.domain.event.history import HistoryDomainEvent
from src.domain.event_store.base import AggregateType
from src.domain.event_store.exception import CorruptedStreamException
from src.domain.validators.member import MemberHistoryValidator
from src.infra.db.convertors.domain_event import DomainEventModelConvertor
from src.infra.db.convertors.event_store import AggregateStreamModelConvertor
from src.infra.db.models.event_store import DomainEventModel
from src.infra.db.policies.stream import StreamKeyPolicy
from src.infra.db.validators.domain_event import DomainEventModelValidator


@dataclass(
    frozen=True,
    slots=True,
    kw_only=True,
)
class DomainEventModelMapper:
    _validator: DomainEventModelValidator
    _convertor: DomainEventModelConvertor

    def to_orm(
        self,
        event: DomainEvent,
        *,
        observation_id: UUID | None = None,
    ) -> DomainEventModel:
        self._validator.validate(event)

        return self._convertor.to_orm(event, observation_id=observation_id)

    def from_orm(self, model: DomainEventModel) -> DomainEvent:
        event = self._convertor.from_orm(model, self._validator.resolve(model))
        self._validator.validate_fields(event)

        return event

    def from_stream(
        self,
        rows: Iterable[DomainEventModel],
        *,
        version: int,
        aggregate_type: str,
        stream_key: str,
    ) -> list[DomainEvent]:
        events: list[DomainEvent] = []

        for row in rows:
            if row.aggregate_version != len(events) + 1:
                raise CorruptedStreamException()

            event = self.from_orm(row)

            if not isinstance(event, HistoryDomainEvent):
                raise CorruptedStreamException()

            key = StreamKeyPolicy.for_event(event)

            if (
                key.aggregate_type != aggregate_type
                or AggregateStreamModelConvertor.encode_key(key) != stream_key
            ):
                raise CorruptedStreamException()

            events.append(event)

        if len(events) != version:
            raise CorruptedStreamException()

        if aggregate_type == AggregateType.GUILD_MEMBER:
            try:
                MemberHistoryValidator.validate_references(
                    events, stored_version=version
                )

            except InvalidFactRevisionException as err:
                raise CorruptedStreamException() from err

        if events and aggregate_type == AggregateType.MEMBER_RECONCILIATION:
            try:
                MemberReconciliationAggregate.rehydrate(events)
            except MemberReconciliationAggregateException as err:
                raise CorruptedStreamException() from err

        return events
