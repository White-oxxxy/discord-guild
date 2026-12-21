import asyncio
from collections.abc import Callable
from typing import Any


class ConnectionCut:
    def __init__(self, port: int) -> None:
        self.port = port
        self.transports: list[asyncio.Transport] = []
        self.offline = False
        self.refused = asyncio.Event()
        self.connect = asyncio.get_running_loop().create_connection

    async def open(
        self,
        factory: Callable[[], asyncio.Protocol],
        host: str | None = None,
        port: int | None = None,
        **kwargs: Any,
    ) -> tuple[asyncio.Transport, asyncio.Protocol]:
        if port == self.port and self.offline:
            self.refused.set()
            raise ConnectionRefusedError()

        if host is None or port is None:
            return await self.connect(factory, **kwargs)

        transport, protocol = await self.connect(factory, host, port, **kwargs)

        if port == self.port:
            self.transports.append(transport)

        return transport, protocol

    def disconnect(self) -> None:
        self.offline = True
        assert any(not item.is_closing() for item in self.transports)

        for transport in self.transports:
            transport.abort()
