import asyncio
from collections.abc import AsyncIterator
from contextlib import suppress

from dishka import Provider, Scope, decorate, provide

from src.infra.adapters.event_store.notifications import ReviewNotifications
from src.infra.adapters.taskiq.factory import TaskiqKafkaBrokerFactory
from src.infra.adapters.taskiq.sender import ReviewSignalSender
from src.infra.adapters.taskiq.settings import SignalSenderSettings, TaskiqKafkaSettings
from src.infra.db.session import WriteSession


class SignalSenderProvider(Provider):
    @provide(scope=Scope.APP)
    async def notifications(
        self,
        factory: TaskiqKafkaBrokerFactory,
        kafka: TaskiqKafkaSettings,
        settings: SignalSenderSettings,
    ) -> AsyncIterator[ReviewNotifications]:
        notifications = ReviewNotifications()
        sender = ReviewSignalSender(
            _notifications=notifications,
            _broker=factory.create(),
            _kafka=kafka,
            _settings=settings,
        )
        task = asyncio.create_task(sender.run())

        try:
            yield notifications
        finally:
            task.cancel()

            with suppress(asyncio.CancelledError):
                await task

    @decorate
    def writer_session(
        self, session: WriteSession, notifications: ReviewNotifications
    ) -> WriteSession:
        notifications.attach(session)

        return session
