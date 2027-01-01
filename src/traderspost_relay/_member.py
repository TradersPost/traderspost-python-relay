"""A person, as this process knows them: their sign-ins, their live data and your own code for them."""

import asyncio
import logging
from typing import TYPE_CHECKING

from traderspost.streaming import Endpoint, Subscription

from traderspost_relay._line import Line
from traderspost_relay._own_code import OwnCode
from traderspost_relay._sessions import Session
from traderspost_relay.config import Person
from traderspost_relay.refused import Refused, sign_in_ended

if TYPE_CHECKING:
    from traderspost_relay._people import People

log = logging.getLogger("traderspost_relay")


def endpoint_of(subscription: Subscription) -> Endpoint:
    channels = set(subscription.channels)
    if channels <= {"quotes", "bars"}:
        return "market"

    return "trading" if channels <= {"orders", "positions"} else "events"


class Member:
    def __init__(self, people: "People", key: str, account_id: str, name: str) -> None:
        self.people = people
        self.key = key
        self.sessions: list[Session] = []
        self.over = False
        self.person = Person(account_id, name, people.api.client(self.access_token), self._subscribe)
        self.own = OwnCode(self)
        # How many devices are connected here, and since when there are none.
        self._devices = 0
        self._last_left = 0.0
        self._lines: dict[Endpoint, Line] = {}
        self._owned: dict[Endpoint, list[Subscription]] = {}  # what your own code asked for

    def end(self, code: int, reason: str) -> None:
        """Ends everything for the person in this process."""
        self.over = True
        self.disconnect(code, reason)
        for line in self._lines.values():
            line.stop()
        self.own.look()

    def disconnect(self, code: int, reason: str, of: Session | None = None) -> None:
        """Disconnects the devices, or those of one sign-in."""
        for line in self._lines.values():
            line.disconnect(code, reason, of)

    async def access_token(self) -> str:
        return (await self.token())[0]

    async def token(self) -> tuple[str, Session]:
        """A token of any sign-in of the person that is not over."""
        last = sign_in_ended()
        for who in list(self.sessions):
            if who.ends <= self.people.times.now():
                self.people.sessions.drop(who)

                continue
            try:
                return await who.access_token(), who
            except Refused as no:
                last = no
                if no.status == 401:
                    self.people.sessions.drop(who)

        raise last

    def last(self, who: Session) -> None:
        """Puts a sign-in behind the others, so that another one is used first."""
        if who in self.sessions:
            self.sessions.remove(who)
            self.sessions.append(who)

    # --- Its live data ------------------------------------------------------------------------------------------------

    def line(self, endpoint: Endpoint) -> Line:
        if endpoint not in self._lines:
            self._lines[endpoint] = Line(self, endpoint)

        return self._lines[endpoint]

    def arrived(self) -> None:
        self._devices += 1
        self.own.need()

    def device_left(self) -> None:
        """What nobody needs any more ends a little later."""
        self._devices -= 1
        self._last_left = self.people.times.now()
        asyncio.get_running_loop().call_later(self.people.times.linger + 0.001, self._look)

    def _look(self) -> None:
        self._settle()
        self.own.look()

    @property
    def wanted(self) -> bool:
        """Whether your own code should run for the person."""
        if self.over:
            return False
        if self.people.config.always_on or self._devices > 0:
            return True

        return self.people.times.now() - self._last_left < self.people.times.linger

    def _settle(self) -> None:
        """Ends the connections to TradersPost that nobody needs."""
        for endpoint, line in list(self._lines.items()):
            if not self._owned.get(endpoint) and line.unused:
                del self._lines[endpoint]
                line.stop()

    # --- What your own code asked for ---------------------------------------------------------------------------------

    def _subscribe(self, subscription: Subscription) -> None:
        if not self.own.runs:
            log.warning("Nothing was subscribed: your own code does not run for this person here. Subscribe in start.")

            return
        endpoint = endpoint_of(subscription)
        self._owned.setdefault(endpoint, []).append(subscription)
        # A new line asks for all that is owned when it connects.
        self.line(endpoint).subscribe(subscription)

    def owned(self, endpoint: Endpoint) -> list[Subscription]:
        return self._owned.get(endpoint, [])

    def own_code_ended(self) -> None:
        owned, self._owned = self._owned, {}
        for endpoint, line in self._lines.items():
            line.unsubscribe_owned(owned.get(endpoint, []))
        self._settle()
