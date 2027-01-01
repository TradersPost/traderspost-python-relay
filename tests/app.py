"""One process of an app, and the client that calls it."""

import asyncio
import json
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit

import httpx
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from traderspost import Scope, code_challenge
from traderspost.stream_messages import Message
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed
from websockets.typing import Subprotocol

from tests.fake import FakeTradersPost
from tests.web import Web
from traderspost_relay import Allow, Change, Config, MemoryStore, Person, Relay, Store
from traderspost_relay._times import Times

CLIENT = "com.example.app://signed-in"
SECRET = "0123456789abcdef0123456789abcdef"
VERIFIER = "v" * 43


def told(answer: httpx.Response, name: str) -> str:
    """What stands in the address that the answer sends the person to."""
    return parse_qs(urlsplit(answer.headers["location"]).query)[name][0]


class Phone:
    """The live connection of a device."""

    def __init__(self, socket: ClientConnection) -> None:
        self._socket = socket

    async def text(self) -> str:
        return str(await asyncio.wait_for(self._socket.recv(), 5))

    async def next(self) -> dict[str, Any]:
        got: dict[str, Any] = json.loads(await self.text())

        return got

    async def ask(self, **command: Any) -> None:
        await self._socket.send(json.dumps(command))

    async def subscribe(self, *channels: str, **more: Any) -> str:
        await self.ask(op="subscribe", id="mine", channels=channels, **more)
        got = await self.next()
        assert (got["type"], got["id"]) == ("subscribed", "mine")

        return str(got["subscription_id"])

    async def closed(self) -> int | None:
        """Reads until the end, and says with which code."""
        try:
            while True:
                await self.text()
        except ConnectionClosed:
            return self._socket.close_code

    async def close(self) -> None:
        await self._socket.close()


class App:
    """Those with the same store and secret share the sign-ins."""

    def __init__(
        self,
        fake: FakeTradersPost,
        *,
        store: Store | None = None,
        secret: str = SECRET,
        times: Times | None = None,
        more: Sequence[Allow] = (),
        always_on: bool = False,
        start: Callable[[Person], Awaitable[None]] | None = None,
        happened: Callable[[Person, Message], Awaitable[None]] | None = None,
        before: Callable[[Change], Awaitable[None]] | None = None,
        after: Callable[[Change], Awaitable[None]] | None = None,
    ) -> None:
        self.fake = fake
        self.web = Web()
        self.times = times or Times()
        self._http = httpx.AsyncClient()
        self._phones: list[ClientConnection] = []
        config = Config(
            name="test",
            api=fake.web.address,
            # All processes of an app have one address.
            address="https://server.test" if store else self.web.address,
            client_addresses=[CLIENT, "http://localhost/"],
            allowed=[
                Allow("GET", r"/v1(/[A-Za-z0-9%][A-Za-z0-9._~:=!%-]*)+"),
                Allow("POST", "/v1/streaming/sessions"),
                *more,
            ],
            scopes=[
                Scope.READ_ACCOUNT,
                Scope.READ_TRADING,
                Scope.WRITE_TRADING_PAPER,
                Scope.STREAM_MARKET,
                Scope.STREAM_TRADING,
            ],
            store=store,
            secret=secret,
            always_on=always_on,
            start=start,
            happened=happened,
            before=before,
            after=after,
        )
        try:
            self.relay = Relay(config, _times=self.times)
        except ValueError:
            self.web._socket.close()
            raise
        self.relay.handle("GET /hello", _hello)
        self.relay.handle("GET /notes/{id}", _note)

    async def start(self) -> "App":
        await self.relay.start()
        await self.web.start(self.relay)

        return self

    async def stop(self) -> None:
        await self.relay.stop()
        await self.web.stop()
        await self._http.aclose()
        for phone in self._phones:
            await phone.close()

    async def call(self, method: str, path: str, token: str = "", body: str = "") -> httpx.Response:
        form = path.startswith("/oauth/")
        headers = {
            "Idempotency-Key": "one",
            "Content-Type": "application/x-www-form-urlencoded" if form else "application/json",
        }
        if token:
            headers["Authorization"] = f"Bearer {token}"
        # As it is: httpx would resolve the dots.
        target = {"target": path.encode()}

        return await self._http.request(method, self.web.address, headers=headers, content=body, extensions=target)

    # --- The sign-in --------------------------------------------------------------------------------------------------

    async def ask(self, address: str = CLIENT, scope: str = "read:account") -> httpx.Response:
        asked = {
            "redirect_uri": address,
            "state": "mine",
            "scope": scope,
            "code_challenge": code_challenge(VERIFIER),
            "code_challenge_method": "S256",
        }

        return await self.call("GET", f"/oauth/authorize?{urlencode(asked)}")

    async def come_back(self, state: str | None = None, **answer: str) -> httpx.Response:
        """TradersPost sends the person back."""
        state = state or told(await self.ask(), "state")
        sent = {"state": state, "iss": self.fake.web.address, **(answer or {"code": "tp-code"})}

        return await self.call("GET", f"/oauth/back?{urlencode(sent)}")

    async def take(self, code: str, verifier: str = VERIFIER) -> httpx.Response:
        body = urlencode({"code": code, "redirect_uri": CLIENT, "code_verifier": verifier})

        return await self.call("POST", "/oauth/token", "", body)

    async def sign_in(self) -> str:
        taken = await self.take(told(await self.come_back(), "code"))

        return str(taken.json()["access_token"])

    async def sign_out(self, token: str) -> httpx.Response:
        return await self.call("POST", "/oauth/revoke", "", urlencode({"token": token}))

    # --- The live data ------------------------------------------------------------------------------------------------

    async def ticket(self, token: str, endpoint: str) -> str:
        answer = await self.call("POST", "/v1/streaming/sessions", token, "{}")
        assert answer.status_code == 201, answer.text

        return str(answer.json()["endpoints"][endpoint]["ticket"])

    async def dial(self, ticket: str, endpoint: str) -> Phone:
        """A device connects, as a browser does."""
        address = f"{self.web.address.replace('http:', 'ws:')}/stream/{endpoint}"
        protocols = [Subprotocol("traderspost.v1"), Subprotocol(f"ticket.{ticket}")]
        socket = await connect(address, subprotocols=protocols, ping_interval=None, close_timeout=1)
        self._phones.append(socket)

        return Phone(socket)

    async def phone(self, token: str, endpoint: str) -> Phone:
        phone = await self.dial(await self.ticket(token, endpoint), endpoint)
        assert (await phone.next())["type"] == "hello"

        return phone


async def _hello(request: Request, who: Person) -> Response:
    return JSONResponse({"hello": (await who.client.account.get()).name})


async def _note(request: Request, who: Person) -> Response:
    return JSONResponse({"id": request.path_params["id"]})


class OpenStore:
    """A store in memory that can be looked into, that takes a moment as a database does, and that can fail."""

    def __init__(self) -> None:
        self.values: dict[str, bytes] = {}
        self.broken = False
        self._inner = MemoryStore()

    async def _wait(self) -> None:
        await asyncio.sleep(0.001)
        if self.broken:
            raise OSError("gone")

    async def get(self, key: str, /) -> bytes | None:
        await self._wait()

        return await self._inner.get(key)

    async def put(self, key: str, value: bytes, ends: datetime, /) -> None:
        await self._wait()
        self.values[key] = value
        await self._inner.put(key, value, ends)

    async def delete(self, key: str, /) -> bool:
        await self._wait()

        return await self._inner.delete(key)

    async def keys(self, prefix: str, /) -> list[str]:
        await self._wait()

        return await self._inner.keys(prefix)

    async def claim(self, key: str, holder: str, seconds: float, /) -> bool:
        await self._wait()

        return await self._inner.claim(key, holder, seconds)
