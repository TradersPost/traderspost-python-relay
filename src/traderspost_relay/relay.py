"""Answers the client."""

import contextlib
import logging
import re
from collections.abc import Awaitable, Callable
from urllib.parse import unquote

from starlette.requests import HTTPConnection, Request
from starlette.responses import Response
from starlette.types import Receive, Scope, Send
from starlette.websockets import WebSocket, WebSocketDisconnect
from traderspost import ApiError, TradersPostError

from traderspost_relay import _server
from traderspost_relay._api import Api
from traderspost_relay._calls import Calls
from traderspost_relay._devices import Devices
from traderspost_relay._people import People
from traderspost_relay._sign_in import SignIn
from traderspost_relay._times import Times
from traderspost_relay._vault import Vault
from traderspost_relay.config import Config, Person
from traderspost_relay.refused import Refused, not_found

log = logging.getLogger("traderspost_relay")

Answer = Callable[[Request, Person], Awaitable[Response]]


class Relay:
    """What stands between the client of an app and TradersPost. It connects to nothing before it is needed.

    It is an ASGI app. ``serve()`` runs it. To run it with a server of your own, call ``start()`` before and ``stop()``
    after, or let the server do that with the lifespan protocol.

    All of it shares one event loop: code of yours that waits must let the others go on.
    """

    def __init__(self, config: Config, *, _times: Times | None = None) -> None:
        times = _times or Times()
        self._api = Api(config.api, config.http_client)
        self._owns_http = config.http_client is None
        vault = Vault(config.store, config.secret, times)
        self._people = People(config, self._api, vault, times)
        self._devices = Devices(self._people, config.address)
        self._calls = Calls(config, self._api, self._people, self._devices)
        sign_in = SignIn(config, self._api, vault, self._people, times)
        self._routes: dict[tuple[str, str], Callable[[Request], Awaitable[Response]]] = {
            ("GET", "/.well-known/oauth-authorization-server"): sign_in.about,
            ("POST", "/oauth/register"): sign_in.register,
            ("GET", "/oauth/authorize"): sign_in.authorize,
            ("GET", "/oauth/back"): sign_in.come_back,
            ("POST", "/oauth/token"): sign_in.token,
            ("POST", "/oauth/revoke"): sign_in.revoke,
        }
        self._own: list[tuple[str, re.Pattern[str], Answer]] = []

    def handle(self, call: str, answer: Answer) -> None:
        """Adds a call of your own for people who are signed in, such as ``GET /hello``. In ``GET /notes/{id}`` the id is
        ``request.path_params["id"]``."""
        method, _, path = call.partition(" ")
        pattern = re.sub(r"\\\{(\w+)\\\}", r"(?P<\1>[^/]+)", re.escape(path))
        self._own.append((method, re.compile(pattern), answer))

    async def serve(self, host: str, port: int) -> None:
        """Listens until the process is told to stop. Then it ends the connections, and returns when your own code has
        stopped for everybody, so another process can go on with it at once."""
        await _server.serve(self, host, port)

    async def start(self) -> None:
        """With ``always_on`` your own code begins for everybody who is signed in."""
        self._people.start()

    async def stop(self) -> None:
        """Ends the live connections and your own code."""
        await self._people.stop()
        if self._owns_http:
            await self._api.http.aclose()

    def _close(self) -> None:
        self._people.close()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            await self._lifespan(receive, send)
        elif scope["type"] == "websocket":
            await self._connect(WebSocket(scope, receive, send))
        else:
            response = await self._answer(Request(scope, receive))
            await response(scope, receive, send)

    async def _lifespan(self, receive: Receive, send: Send) -> None:
        await receive()
        await self.start()
        await send({"type": "lifespan.startup.complete"})
        await receive()
        await self.stop()
        await send({"type": "lifespan.shutdown.complete"})

    async def _connect(self, socket: WebSocket) -> None:
        try:
            path = _path(socket)
            if not path.startswith("/stream/"):
                raise not_found()
            await self._devices.connect(socket, path.removeprefix("/stream/"))
        except WebSocketDisconnect:
            pass  # it did not wait
        except Exception as error:
            if "websocket.http.response" in socket.scope.get("extensions", {}):
                with contextlib.suppress(WebSocketDisconnect):
                    await socket.send_denial_response(_open(_refusal(error)))
            else:
                await socket.close()

    async def _answer(self, request: Request) -> Response:
        if request.method == "OPTIONS" and "access-control-request-method" in request.headers:
            asked = request.headers.get("access-control-request-headers", "")

            return _open(
                Response(
                    status_code=204,
                    headers={
                        "Access-Control-Allow-Methods": "GET, POST, PUT, PATCH, DELETE",
                        "Access-Control-Allow-Headers": asked,
                        "Access-Control-Max-Age": "600",
                    },
                )
            )
        try:
            return _open(await self._route(request))
        except Exception as error:
            return _open(_refusal(error))

    async def _route(self, request: Request) -> Response:
        # As it came: it is not decoded and no dots are resolved.
        path = _path(request)
        if path.startswith("/v1/"):
            return await self._calls.pass_on(request, path)
        known = self._routes.get((request.method, path))
        if known is not None:
            return await known(request)

        for method, pattern, answer in self._own:
            found = pattern.fullmatch(path)
            if method == request.method and found is not None:
                request.scope["path_params"] = {name: unquote(value) for name, value in found.groupdict().items()}
                who = await self._people.sessions.of(request)
                # Renewed here if needed, so that a sign-in that has ended is a 401 and not a failed call.
                await who.access_token()

                return await answer(request, (await self._people.joined(who)).person)

        raise not_found()


def _path(asked: HTTPConnection) -> str:
    raw: bytes = asked.scope.get("raw_path") or asked.scope["path"].encode()

    return raw.decode("latin-1")


def _open(response: Response) -> Response:
    """Any page may ask, as only the client has a token. There are no cookies."""
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Expose-Headers"] = "*"

    return response


def _refusal(error: Exception) -> Response:
    if isinstance(error, TradersPostError) and isinstance(error.__cause__, Refused):
        error = error.__cause__  # there was no token for a call of your own
    if isinstance(error, Refused):
        if error.__cause__ is not None:
            log.warning("%s %s", error, error.__cause__)

        return error.response()
    if isinstance(error, TradersPostError):
        # TradersPost refused a call of your own, or did not answer.
        status = error.status if isinstance(error, ApiError) and error.status and error.status >= 400 else 502

        return Refused(status, "traderspost_failed", "TradersPost did not do this.").response()
    log.error("A request failed", exc_info=error)

    return Refused(500, "failed", "This did not work.").response()
