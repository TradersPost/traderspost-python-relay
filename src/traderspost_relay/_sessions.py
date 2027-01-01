"""The sign-ins. They are in the store, and those that this process used are here too."""

import asyncio
import logging
import re
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from starlette.requests import Request
from traderspost import OAuthError, TradersPostError

from traderspost_relay import _times
from traderspost_relay._api import Api
from traderspost_relay._times import Times
from traderspost_relay._together import Together
from traderspost_relay._tokens import Registered, Tokens
from traderspost_relay._vault import StoreFailed, Vault, hashed
from traderspost_relay.refused import Refused, not_ready, sign_in_ended

if TYPE_CHECKING:
    from traderspost_relay._member import Member

log = logging.getLogger("traderspost_relay")
_BEARER = re.compile(r"Bearer +(\S+)", re.IGNORECASE)


class Session:
    """A device that is signed in, as this process knows it. The store has the truth."""

    def __init__(self, key: str, kept: dict[str, Any], api: Api, vault: Vault, times: Times) -> None:
        self.key = key
        self.app = Registered(**kept["app"])
        self.scopes: list[str] = kept["scopes"]
        self.ends: float = kept["ends"]
        self.checked = times.now()
        self.member: Member | None = None
        self.over = False  # one that is over joins nobody
        self.joining: Together[Member] | None = None  # looks up the person
        self._tokens = Tokens(**kept["tokens"])
        self._api = api
        self._vault = vault
        self._times = times
        self._renewing = Together(self._renew)

    @property
    def at(self) -> str:
        return f"session/{self.key}"

    @property
    def person_at(self) -> str:
        return f"person/{self.key}"

    async def access_token(self) -> str:
        """The token for TradersPost, renewed when it is about to end. After a renewal the access token from before works
        until its own end, so another process can go on with it."""
        if self._tokens.expired(self._times.now()):
            return await self._renewing.run()

        return self._tokens.access

    async def _renew(self) -> str:
        # Only with the claim, as a refresh token works once.
        async with self._vault.alone(f"renew/{self.key}", _times.RENEWAL):
            kept = await self._vault.load(self.at)
            if kept is None:
                raise sign_in_ended()
            self._tokens = Tokens(**kept["tokens"])
            if not self._tokens.expired(self._times.now()):
                return self._tokens.access  # another process renewed it
            if not self._tokens.refresh:
                raise sign_in_ended()
            try:
                self._tokens = Tokens.of(await self._api.oauth(self.app).refresh(self._tokens.refresh))
            except OAuthError as no:
                if no.status is not None and 400 <= no.status < 500 and no.status != 429:
                    await self._vault.delete(self.at)
                    raise sign_in_ended() from None
                raise not_ready() from no
            except TradersPostError as no:
                # It is tried again at the next call. When TradersPost did renew it and only the answer was lost, that ends
                # the sign-in, which nobody could have used any more. When it did not, such as while it was down, nobody is
                # signed out.
                raise not_ready() from no
            await self._save({**kept, "tokens": self._tokens.kept()})

            return self._tokens.access

    async def _save(self, kept: dict[str, Any]) -> None:
        """Keeps the new tokens. Without it the sign-in ends with this process, so it tries more than once."""
        for left in (2, 1, 0):
            try:
                return await self._vault.save(self.at, kept, kept["ends"])
            except StoreFailed as failed:
                if left == 0:
                    log.error("New tokens were not saved, so somebody has to sign in again later: %s", failed.why)
                else:
                    await asyncio.sleep(0.5)


class Sessions:
    """Knows the sign-ins. ``left`` is told when one is over, or not wanted here any more."""

    def __init__(self, api: Api, vault: Vault, times: Times, left: Callable[[Session], None]) -> None:
        self._api = api
        self._vault = vault
        self._times = times
        self._left = left
        self._known: dict[str, Session] = {}

    async def of(self, request: Request) -> Session:
        """Who sent the request. It is a 401 when nobody is signed in."""
        found = _BEARER.fullmatch(request.headers.get("authorization", ""))
        who = await self.find(hashed(found[1])) if found else None
        if who is None:
            raise Refused(401, "unauthorized", "Sign in first.")

        return who

    async def find(self, key: str, *, now: bool = False) -> Session | None:
        """A sign-in by its key, or None when there is none. What this process knows is compared with the store once a
        minute, or ``now``."""
        who = self._known.get(key)
        if who is not None and who.ends <= self._times.now():
            self.drop(who)

            return None
        if who is not None and not now and self._times.now() - who.checked < self._times.check_every:
            return who
        try:
            kept = await self._vault.load(f"session/{key}")
        except StoreFailed as failed:
            if who is None:
                raise
            log.warning("The store did not say whether a sign-in still counts, so it does: %s", failed.why)

            return who
        if kept is not None:
            return self.remember(key, kept)
        if who is not None:
            self.drop(who)

        return None

    def remember(self, key: str, kept: dict[str, Any]) -> Session:
        """Makes the one session of this process for a sign-in. Two would renew the same token."""
        who = self._known.get(key)
        if who is not None:
            who.checked = self._times.now()

            return who
        for old in [one for one in self._known.values() if one.ends <= self._times.now()]:
            self.drop(old)
        self._known[key] = who = Session(key, kept, self._api, self._vault, self._times)

        return who

    async def forget(self, who: Session) -> None:
        """Ends a sign-in, here and in the store. The other processes find out within a minute."""
        for key in (who.at, who.person_at):
            try:
                await self._vault.delete(key)
            except StoreFailed as failed:
                log.warning("A sign-in that is over is still in the store: %s", failed.why)
        self.drop(who)

    def drop(self, who: Session) -> None:
        """Ends a sign-in in this process."""
        if self._known.get(who.key) is who:
            del self._known[who.key]
        self._left(who)

    def known(self) -> dict[str, Session]:
        """Those that this process knows, by their key in the store."""
        return {who.at: who for who in self._known.values()}
