"""Passes the allowed calls on to TradersPost."""

import asyncio
import logging
import re

from starlette.requests import ClientDisconnect, Request
from starlette.responses import Response

from traderspost_relay._api import Api
from traderspost_relay._devices import Devices
from traderspost_relay._people import People
from traderspost_relay.config import Change, Config
from traderspost_relay.refused import Refused

log = logging.getLogger("traderspost_relay")

_LARGEST = 1 << 20
_ELSEWHERE = re.compile(r"%2e|(?:^|[/\\]|%2f|%5c)\.\.?(?:$|[/\\]|%2f|%5c)", re.IGNORECASE)
"""A . or .. as a part of a path, also between encoded slashes, and %2e, which stands for a dot. They lead to another
path, whatever the patterns of the app say."""
_SLOWEST = 30
"""A call has to arrive in this time."""
_SENT_ON = ("Accept", "Content-Type", "Idempotency-Key")
_SENT_BACK = ("Content-Type", "Retry-After", "X-Request-Id")


async def body_of(request: Request) -> bytes:
    """What the client sent, when it is not too large."""
    too_large = Refused(413, "too_large", "The call is too large.")
    length = request.headers.get("content-length", "")
    if length.isdecimal() and int(length) > _LARGEST:
        raise too_large

    async def read() -> bytes:
        body = bytearray()
        async for part in request.stream():
            body += part
            if len(body) > _LARGEST:
                raise too_large

        return bytes(body)

    try:
        return await asyncio.wait_for(read(), _SLOWEST)
    except (ClientDisconnect, asyncio.TimeoutError):
        raise Refused(400, "invalid_request", "The call did not arrive whole.") from None


class Calls:
    def __init__(self, config: Config, api: Api, people: People, devices: Devices) -> None:
        self._config = config
        self._api = api
        self._people = people
        self._devices = devices

    def _may(self, method: str, path: str) -> bool:
        return not _ELSEWHERE.search(path) and any(one.matches(method, path) for one in self._config.allowed)

    async def pass_on(self, request: Request, path: str) -> Response:
        """``path`` is as it came: it is not decoded."""
        who = await self._people.sessions.of(request)
        method = request.method
        if not self._may(method, path):
            raise Refused(403, "not_allowed_here", "The server of this app does not pass on this call.")
        body = await body_of(request)

        # Opening live data changes nothing, and is not for your own code.
        opening = method == "POST" and path == "/v1/streaming/sessions"
        before, after = self._config.before, self._config.after
        change = None
        if method != "GET" and not opening and (before or after):
            member = await self._people.joined(who)
            change = Change(member.person, method, path, body)
            if before is not None:
                await before(change)
                body = change.body

        headers = {name: request.headers[name] for name in _SENT_ON if name in request.headers}
        headers["Authorization"] = f"Bearer {await who.access_token()}"
        query = request.scope["query_string"].decode("latin-1")
        answer = await self._api.send(method, f"{path}?{query}" if query else path, headers, body)
        if opening and answer.status_code == 201:
            return await self._devices.session(who, answer.content)

        if change is not None and after is not None:
            change.status, change.answer = answer.status_code, answer.content
            try:
                await after(change)
            except Exception:
                # The call was made: the client must hear what came of it.
                log.exception("Your own code failed")

        sent_back = {name: answer.headers[name] for name in _SENT_BACK if name in answer.headers}

        return Response(answer.content, answer.status_code, sent_back)
