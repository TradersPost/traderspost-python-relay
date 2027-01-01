"""The web server, for ``Relay.serve()``."""

import asyncio
import contextlib
import logging
import signal
import socket
import sys
import threading
import time
from collections.abc import Iterator
from typing import TYPE_CHECKING

import uvicorn
from starlette.types import ASGIApp
from uvicorn.protocols.websockets.websockets_sansio_impl import WebSocketsSansIOProtocol

if TYPE_CHECKING:
    from traderspost_relay.relay import Relay

log = logging.getLogger("traderspost_relay")

_LARGEST_COMMAND = 1 << 15
_LONGEST_STOP = 30
_GOODBYES = 2
"""How long the devices have to take their goodbye."""
_ENOUGH = 1 << 16
"""Open files, where the system sets no limit but does not allow that either."""
_HANG_UP = 12
"""A device that does not even take the end of its connection is cut off. Those that do have 10 seconds to answer it."""


class _Socket(WebSocketsSansIOProtocol):
    async def run_asgi(self) -> None:
        await super().run_asgi()
        self.loop.call_later(_HANG_UP, self.transport.abort)


class _Server(uvicorn.Server):
    def __init__(self, config: uvicorn.Config, relay: "Relay") -> None:
        super().__init__(config)
        self._relay = relay

    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        """Unlike uvicorn it does not raise the signal again at the end, so that what comes after ``serve()`` is done."""
        if threading.current_thread() is not threading.main_thread():
            yield
            return
        before = {sig: signal.signal(sig, self.handle_exit) for sig in (signal.SIGINT, signal.SIGTERM)}
        try:
            yield
        finally:
            for sig, handler in before.items():
                signal.signal(sig, handler)

    async def shutdown(self, sockets: list[socket.socket] | None = None) -> None:
        for server in self.servers:
            server.close()
        # The devices hear why they are disconnected, which uvicorn would not tell them. Your own code stops meanwhile.
        self._relay._close()
        until = time.monotonic() + _GOODBYES
        while time.monotonic() < until and any(isinstance(one, _Socket) for one in self.server_state.connections):  # noqa: ASYNC110
            await asyncio.sleep(0.05)
        # The calls that are under way get their answer.
        await super().shutdown(sockets)
        try:
            await asyncio.wait_for(self._relay.stop(), 0.1 if self.force_exit else _LONGEST_STOP)
        except asyncio.TimeoutError:
            log.error("The server stops, and something was still running.")


def config_of(app: ASGIApp, host: str, port: int) -> uvicorn.Config:
    return uvicorn.Config(
        app,
        host=host,
        port=port,
        ws=_Socket,
        ws_max_size=_LARGEST_COMMAND,
        # Devices ping by themselves, and prices are small.
        ws_ping_interval=None,
        ws_per_message_deflate=False,
        # Longer than that of a proxy in front of it, which would otherwise send a call into a closed connection.
        timeout_keep_alive=75,
        timeout_graceful_shutdown=_LONGEST_STOP,
        log_config=None,
        log_level=logging.WARNING,
        access_log=False,  # an address of a sign-in has a code in it
        server_header=False,
        lifespan="off",
        interface="asgi3",
        proxy_headers=False,
    )


def most_connections() -> int | None:
    """Lets this process have as many connections as the system allows, and says how many that is. Windows has no such
    limit."""
    if sys.platform == "win32":
        return None
    import resource

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    for more in (hard, _ENOUGH):
        if soft != resource.RLIM_INFINITY and (more == resource.RLIM_INFINITY or more > soft):
            with contextlib.suppress(ValueError, OSError):
                resource.setrlimit(resource.RLIMIT_NOFILE, (more, hard))
                break
    now = resource.getrlimit(resource.RLIMIT_NOFILE)[0]

    return None if now == resource.RLIM_INFINITY else now


async def serve(relay: "Relay", host: str, port: int) -> None:
    most = most_connections()
    # A third is for the devices, a third for the connections to TradersPost, and the rest for calls and your own code.
    relay._devices.most = None if most is None else most // 3
    await relay.start()
    await _Server(config_of(relay, host, port), relay).serve()
