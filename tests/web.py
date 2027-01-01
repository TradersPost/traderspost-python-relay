"""A web server on a free port of this computer."""

import asyncio
import socket

import uvicorn
from starlette.types import ASGIApp, Receive, Scope, Send

from traderspost_relay import _server


class Web:
    """What answers can be set after the port is known."""

    def __init__(self) -> None:
        self.app: ASGIApp | None = None
        self._socket = socket.create_server(("127.0.0.1", 0))
        self.address = f"http://127.0.0.1:{self._socket.getsockname()[1]}"
        self._server = uvicorn.Server(_server.config_of(self._answer, "", 0))
        self._running: asyncio.Task[None] | None = None

    async def _answer(self, scope: Scope, receive: Receive, send: Send) -> None:
        assert self.app is not None
        await self.app(scope, receive, send)

    async def start(self, app: ASGIApp) -> None:
        self.app = app
        # Without the signals, which belong to pytest.
        self._running = asyncio.create_task(self._server._serve([self._socket]))

    async def stop(self) -> None:
        self._server.should_exit = True
        if self._running is not None:
            await self._running
        self._socket.close()
