from dishka import Scope, provide
from dishka.integrations.taskiq import TaskiqProvider

from src.presentation.taskiq.batch import ReviewBatch, WorkerShutdown


class ReviewProvider(TaskiqProvider):
    batch = provide(ReviewBatch, scope=Scope.APP)
    shutdown = provide(WorkerShutdown, scope=Scope.APP)
