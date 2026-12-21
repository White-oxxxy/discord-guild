from datetime import UTC, datetime
from typing import override

from taskiq import TaskiqMessage, TaskiqMiddleware


class SignalTimestampMiddleware(TaskiqMiddleware):
    @override
    async def pre_send(self, message: TaskiqMessage) -> TaskiqMessage:
        message.labels["created_at"] = datetime.now(UTC).isoformat()

        return message
