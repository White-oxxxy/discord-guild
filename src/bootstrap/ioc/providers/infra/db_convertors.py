from dishka import Provider, Scope, provide

from src.domain.event_store.base import DomainEventTypeMap
from src.infra.adapters.event_store.mapper import DomainEventModelMapper
from src.infra.db.convertors.contracts import create_domain_event_type_map
from src.infra.db.convertors.domain_event import DomainEventModelConvertor
from src.infra.db.convertors.event_store import AggregateStreamModelConvertor
from src.infra.db.convertors.inbox import InboxMessageModelConvertor
from src.infra.db.convertors.outbox import OutboxMessageModelConvertor
from src.infra.db.validators.domain_event import DomainEventModelValidator


class DatabaseConvertorsProvider(Provider):
    scope = Scope.APP

    @provide
    def domain_event_type_map(self) -> DomainEventTypeMap:
        return create_domain_event_type_map()

    aggregate_stream = provide(AggregateStreamModelConvertor)
    domain_validator = provide(DomainEventModelValidator)
    domain_convertor = provide(DomainEventModelConvertor)
    domain_event_mapper = provide(DomainEventModelMapper)
    inbox = provide(InboxMessageModelConvertor)
    outbox = provide(OutboxMessageModelConvertor)
