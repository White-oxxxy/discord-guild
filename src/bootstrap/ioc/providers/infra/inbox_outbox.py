from dishka import Provider, Scope, provide

from src.infra.adapters.inbox_outbox.adapters.inbox import SQLAlchemyInboxAdapter
from src.infra.adapters.inbox_outbox.adapters.outbox import SQLAlchemyOutboxAdapter
from src.infra.adapters.inbox_outbox.ports.inbox import Inbox
from src.infra.adapters.inbox_outbox.ports.outbox import Outbox


class InboxOutboxProvider(Provider):
    inbox = provide(SQLAlchemyInboxAdapter, provides=Inbox, scope=Scope.REQUEST)
    outbox = provide(SQLAlchemyOutboxAdapter, provides=Outbox, scope=Scope.REQUEST)
