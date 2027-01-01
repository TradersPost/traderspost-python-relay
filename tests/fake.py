"""A pretend TradersPost."""

import asyncio
import json
from typing import Any
from urllib.parse import parse_qsl

from starlette.requests import Request
from starlette.responses import Response
from starlette.types import Receive, Scope, Send
from starlette.websockets import WebSocket, WebSocketDisconnect

from tests.web import Web

ACCOUNT = (
    '{"id": "00000000-0000-4000-b000-000000000001", "name": "Test account", "status": "paid",'
    ' "timezone": "America/New_York", "is_active": true}'
)


class FakeSocket:
    """TradersPost's end of a live connection."""

    def __init__(self, socket: WebSocket, endpoint: str, token: str) -> None:
        self.endpoint = endpoint
        self.token = token
        self.refuses = ""  # a channel
        self._socket = socket
        self._asked: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._ended = asyncio.Event()
        self._count = 0

    async def serve(self) -> None:
        await self.say(
            {
                "type": "hello",
                "protocol": "traderspost.stream.v1",
                "session_id": "theirs",
                "expires_at": "2099-01-01T00:00:00Z",
                "heartbeat_interval_ms": 25000,
                "limits": {"max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384},
                "accounts": [],
                "sources": [],
            }
        )
        try:
            while True:
                asked = json.loads(await self._socket.receive_text())
                if asked["op"] == "subscribe":
                    await self._subscribed(asked)
                self._asked.put_nowait(asked)
        except WebSocketDisconnect:
            self._ended.set()

    async def _subscribed(self, asked: dict[str, Any]) -> None:
        if asked["channels"] == [self.refuses]:
            return await self.say(
                {"type": "error", "id": asked["id"], "code": "not_found", "message": "No such thing."}
            )
        self._count += 1
        asked["given"] = f"theirs-{self._count}"
        await self.say(
            {
                "type": "subscribed",
                "id": asked["id"],
                "subscription_id": asked["given"],
                "channels": asked["channels"],
                # Less than the SDK expects.
                "accounts": [{"connection_account_id": "a", "state": "active"}],
                "sources": [],
            }
        )

    async def say(self, message: dict[str, Any] | str) -> None:
        await self._socket.send_text(message if isinstance(message, str) else json.dumps(message))

    async def next(self, op: str) -> dict[str, Any]:
        """The next command of this kind that the server sent."""
        while True:
            asked = await asyncio.wait_for(self._asked.get(), 5)
            if asked["op"] == op:
                return asked

    async def subscribed(self) -> str:
        """The id of the next subscription."""
        return str((await self.next("subscribe"))["given"])

    async def close(self, code: int = 1011) -> None:
        await self._socket.close(code)

    async def over(self) -> None:
        """Waits until the server has closed it."""
        await asyncio.wait_for(self._ended.wait(), 5)


class Call:
    def __init__(self, request: Request, body: bytes) -> None:
        query = request.scope["query_string"].decode()
        self.path = request.scope["raw_path"].decode()
        self.target = f"{self.path}?{query}" if query else self.path
        self.token = request.headers.get("authorization", "").removeprefix("Bearer ")
        self.key = request.headers.get("idempotency-key")
        self.cookie = request.headers.get("cookie")
        self.body = body.decode()


class FakeTradersPost:
    """Each sign-in and each renewal gives new tokens, and a refresh token works once. It writes down what it was asked,
    and does what the test says."""

    def __init__(self) -> None:
        self.web = Web()
        self.calls: list[Call] = []
        self.refresh_tokens: set[str] = set()
        self.lasts = 3600
        # It hangs up, is too busy to renew, or refuses every token.
        self.silent = False
        self.busy = False
        self.closed = False
        self.lost = False  # it takes a renewal, and the answer is lost
        self.refused: set[str] = set()  # tokens that open no live data any more
        self._sockets: list[FakeSocket] = []
        self._count = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "websocket":
            return await self._connect(WebSocket(scope, receive, send))
        request = Request(scope, receive)
        answer = await self._answer(request)
        if answer is not None:
            await answer(scope, receive, send)
        else:
            receive.__self__.transport.close()  # type: ignore[attr-defined] # only uvicorn can hang up
            await asyncio.sleep(0.01)

    async def _connect(self, socket: WebSocket) -> None:
        await socket.accept("traderspost.v1")
        token = socket.headers["authorization"].removeprefix("Bearer ")
        one = FakeSocket(socket, socket.url.path.removeprefix("/socket/"), token)
        self._sockets.append(one)
        await one.serve()

    async def _answer(self, request: Request) -> Response | None:
        call = Call(request, await request.body())
        self.calls.append(call)
        form = dict(parse_qsl(call.body))
        renewal = form.get("grant_type") == "refresh_token"
        at = self.web.address
        match call.path:
            case "/.well-known/oauth-authorization-server":
                about = {"issuer": at, "authorization_endpoint": f"{at}/oauth/authorize"}
                for name, path in (("token", "token"), ("registration", "register"), ("revocation", "revoke")):
                    about[f"{name}_endpoint"] = f"{at}/oauth/{path}"

                return _json(200, json.dumps(about))
            case "/oauth/register":
                return _json(201, '{"client_id": "tp-app"}')
            case "/oauth/revoke":
                return _json(200, "")
            case path if self.silent and (renewal or path != "/oauth/token"):
                return None
            case "/oauth/token" if renewal and self.busy:
                return _json(429, '{"error": "temporarily_unavailable"}')
            case "/oauth/token" if renewal and form.get("refresh_token") not in self.refresh_tokens:
                return _json(400, '{"error": "invalid_grant"}')
            case "/oauth/token":
                return self._tokens(form.get("refresh_token", ""))
            case _ if self.closed:
                body = {
                    "type": "about:blank",
                    "title": "Over",
                    "status": 401,
                    "code": "unauthorized",
                    "detail": "Over.",
                }

                return Response(json.dumps(body), 401, media_type="application/problem+json")
            case "/v1/account":
                return _json(200, ACCOUNT)
            case "/v1/streaming/sessions" if call.token in self.refused:
                return _json(401, '{"status": 401, "code": "invalid_token", "detail": "Over."}')
            case "/v1/streaming/sessions":
                return self._session(call.token)
            case path if path.endswith("/orders"):
                return _json(201, '{"order": {"id": "o1"}}')
            case _:
                return _json(200, json.dumps({"asked": call.target}))

    def _tokens(self, refresh: str) -> Response | None:
        self.refresh_tokens.discard(refresh)
        self._count += 1
        self.refresh_tokens.add(f"refresh-{self._count}")
        if self.lost:
            return None
        answer = {
            "access_token": f"access-{self._count}",
            "refresh_token": f"refresh-{self._count}",
            "expires_in": self.lasts,
            "scope": "read:account",
        }

        return _json(200, json.dumps(answer))

    def _session(self, token: str) -> Response:
        at = self.web.address.replace("http:", "ws:")
        endpoints = {
            name: {"url": f"{at}/socket/{name}", "ticket": token, "expires_at": "2099-01-01T00:00:00Z"}
            for name in ("market", "trading")
        }
        limits = {"max_connections": 2, "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384}
        answer = {
            "subprotocol": "traderspost.v1",
            "endpoints": endpoints,
            "accounts": [],
            "extra": {},
            "limits": limits,
        }

        return _json(201, json.dumps(answer))

    def to(self, path: str) -> list[Call]:
        return [one for one in self.calls if one.path == path]

    def connections(self, endpoint: str) -> int:
        return sum(one.endpoint == endpoint for one in self._sockets)

    async def socket(self, endpoint: str, n: int) -> FakeSocket:
        """The connection to an endpoint that came as number ``n``, from 1."""
        for _ in range(500):
            found = [one for one in self._sockets if one.endpoint == endpoint]
            if len(found) >= n:
                return found[n - 1]
            await asyncio.sleep(0.01)
        raise AssertionError(f"There is no connection {n} to {endpoint}.")


def _json(status: int, body: str) -> Response:
    return Response(body, status, {"Set-Cookie": "theirs=1"}, "application/json")
