"""Where the devices of people connect for live data."""

import json
import logging

from starlette.responses import Response
from starlette.websockets import WebSocket
from traderspost.streaming import Endpoint

from traderspost_relay._device import Device, text_of
from traderspost_relay._people import People
from traderspost_relay._sessions import Session
from traderspost_relay._times import written
from traderspost_relay._vault import hashed, make_secret
from traderspost_relay.refused import Refused, not_found

log = logging.getLogger("traderspost_relay")

_PROTOCOL = "traderspost.v1"
_TICKET = 60
"""A ticket opens one connection, soon after it was given."""
_ENDPOINTS: dict[str, Endpoint] = {"market": "market", "trading": "trading", "events": "events"}


class Devices:
    def __init__(self, people: People, address: str) -> None:
        self._people = people
        self._address = "ws" + address.rstrip("/").removeprefix("http")
        self._count = 0
        self.most: int | None = None
        """How many may be connected to this process. ``serve()`` sets it."""

    async def session(self, who: Session, content: bytes) -> Response:
        """Answers the call that opens the live data. It went to TradersPost with the token of the device, so somebody who
        lost access gets no further. Here the addresses and the tickets of TradersPost are replaced by those of this
        server. A ticket is in the store, as the connection can go to another process than the question."""
        try:
            body = json.loads(content)
            theirs = {name: endpoint for name, endpoint in body["endpoints"].items() if isinstance(endpoint, dict)}
        except (ValueError, TypeError, KeyError, AttributeError):
            raise Refused(502, "traderspost_failed", "TradersPost did not do this.") from None
        ends = self._people.times.now() + _TICKET
        for name, endpoint in theirs.items():
            secret = make_secret()
            await self._people.vault.save(f"ticket/{hashed(secret)}", {"session": who.key, "endpoint": name}, ends)
            endpoint["url"] = f"{self._address}/stream/{name}"
            endpoint["ticket"] = secret
            endpoint["expires_at"] = written(ends)
        body["endpoints"] = theirs

        return Response(text_of(body), 201, {"Cache-Control": "no-store"}, "application/json")

    async def take(self, ticket: str, endpoint: str) -> Session | None:
        """The sign-in of a ticket, once, or None when it is not for this endpoint or too old, or the person signed
        out."""
        one = await self._people.vault.take(f"ticket/{hashed(ticket)}")
        if one is None or one["endpoint"] != endpoint:
            return None

        return await self._people.sessions.find(one["session"], now=True)

    async def connect(self, socket: WebSocket, name: str) -> None:
        """Where a device connects. A browser can send the ticket only as a protocol, and others send a header. It is not a
        cookie, so any page may ask."""
        endpoint = _ENDPOINTS.get(name)
        if endpoint is None:
            raise not_found()
        protocols: list[str] = socket.scope.get("subprotocols", [])
        ticket = socket.headers.get("authorization", "").partition(" ")[2]
        for protocol in protocols:
            if protocol.startswith("ticket."):
                ticket = protocol.removeprefix("ticket.")
        if self.most is not None and self._count >= self.most:
            raise Refused(503, "too_many_connections", "Try again in a moment.")
        self._count += 1
        if self._count == self.most:
            log.warning("This process has %d devices, and takes no more", self._count)
        try:
            who = await self.take(ticket, name)
            if who is None:
                raise Refused(401, "unauthorized", "Open a new streaming session.")
            member = await self._people.joined(who)
            await socket.accept(_PROTOCOL if _PROTOCOL in protocols else None)
            await Device(who, member, endpoint, socket, self).serve()
        finally:
            self._count -= 1
