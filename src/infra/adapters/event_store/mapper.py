from dataclasses import dataclass
from uuid import UUID

from src.domain.event.base import DomainEvent
from src.infra.db.convertors.domain_event import DomainEventModelConvertor
from src.infra.db.models.event_store import DomainEventModel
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
