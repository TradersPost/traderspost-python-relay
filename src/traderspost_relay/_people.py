"""Who is there. Two sign-ins share only when they are for the same account and with the same permissions."""

import asyncio
import logging
from collections.abc import Coroutine
from typing import Any

from traderspost import AuthenticationError

from traderspost_relay import _device
from traderspost_relay._api import Api
from traderspost_relay._member import Member
from traderspost_relay._sessions import Session, Sessions
from traderspost_relay._times import Times
from traderspost_relay._together import Together
from traderspost_relay._vault import StoreFailed, Vault
from traderspost_relay.config import Config
from traderspost_relay.refused import not_ready, sign_in_ended

log = logging.getLogger("traderspost_relay")

_CANCEL_AGAIN = 2


class People:
    def __init__(self, config: Config, api: Api, vault: Vault, times: Times) -> None:
        self.config = config
        self.api = api
        self.vault = vault
        self.times = times
        self.sessions = Sessions(api, vault, times, self._left)
        self.stopped = False
        self._members: dict[str, Member] = {}
        self._working: set[asyncio.Task[None]] = set()  # what must end before the process does
        self._watching: asyncio.Task[None] | None = None

    def start(self) -> None:
        if self.config.always_on and self._watching is None and not self.stopped:
            self._watching = self.work(self._watch())

    def close(self) -> None:
        """Ends all live data, and tells your own code to stop."""
        if self.stopped:
            return
        self.stopped = True
        if self._watching is not None:
            self.end(self._watching)
        for member in list(self._members.values()):
            member.end(_device.RESTART, "going_away")

    async def stop(self) -> None:
        """Waits until your own code has stopped."""
        self.close()
        while self._working:
            await asyncio.wait(set(self._working))

    def work(self, do: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        """Does something next to the rest. The server waits for it at the end."""
        task = asyncio.create_task(self._guarded(do))
        self._working.add(task)
        task.add_done_callback(self._working.discard)

        return task

    def end(self, task: asyncio.Task[None]) -> None:
        """Cancels something, more than once if it has to: before Python 3.12 ``asyncio.wait_for()`` can lose it."""

        async def go_on() -> None:
            while not (await asyncio.wait({task}, timeout=_CANCEL_AGAIN))[0]:
                task.cancel()

        task.cancel()
        self.work(go_on())

    @staticmethod
    async def _guarded(do: Coroutine[Any, Any, None]) -> None:
        try:
            await do
        except Exception:
            log.critical("This server has a fault, and something does not run for somebody", exc_info=True)

    # --- The person of a sign-in --------------------------------------------------------------------------------------

    async def joined(self, who: Session) -> Member:
        if who.over:
            raise sign_in_ended()
        if self.stopped:
            raise not_ready()
        if who.member is not None:
            return who.member
        if who.joining is None:
            who.joining = Together(lambda: self._join(who))

        return await who.joining.run()

    def join_soon(self, who: Session) -> None:
        """For a server that is always on, which has nobody that waits for it."""
        if who.member is None:
            self.work(self._join_alone(who))

    async def _join_alone(self, who: Session) -> None:
        try:
            await self.joined(who)
        except Exception as error:
            if isinstance(error, AuthenticationError):
                await self.sessions.forget(who)
            elif not self.stopped:
                log.warning(
                    "Your own code does not run yet for somebody, and is tried again: %s",
                    error,
                    exc_info=error.__cause__,
                )

    async def _join(self, who: Session) -> Member:
        account = await self.vault.load(who.person_at)
        if account is None:
            # Asked once for a sign-in, and then in the store.
            asked = await self.api.client(who.access_token).account.get()
            account = {"id": str(asked.id), "name": asked.name or ""}
            await self.vault.save(who.person_at, account, who.ends)
        if who.over or self.stopped:
            raise sign_in_ended() if who.over else not_ready()  # meanwhile
        key = f"{account['id']} {' '.join(sorted(who.scopes))}"
        member = self._members.get(key)
        if member is None:
            self._members[key] = member = Member(self, key, account["id"], account["name"])
        member.sessions.append(who)
        who.member = member
        if self.config.always_on:
            member.own.need()

        return member

    def _left(self, who: Session) -> None:
        """Ends the live data of a sign-in. The other devices of the person go on, and nothing is left when there are
        none."""
        who.over = True
        member, who.member = who.member, None
        if member is None:
            return
        member.sessions.remove(who)
        member.disconnect(_device.REMOVED, "access_removed", who)
        if not member.sessions:
            del self._members[member.key]
            member.end(_device.REMOVED, "access_removed")

    # --- Always on ----------------------------------------------------------------------------------------------------

    async def _watch(self) -> None:
        """Finds everybody who is signed in, when the server starts and then once a minute, as they may have signed in or
        out in another process."""
        while True:
            try:
                await self._look()
            except StoreFailed as failed:
                log.warning("The store did not say who is signed in: %s", failed.why)
            await asyncio.sleep(self.times.check_every)

    async def _look(self) -> None:
        # Those that are known before the store is asked: one that comes meanwhile is not gone.
        gone = self.sessions.known()
        for key in await self.vault.keys("session/"):
            gone.pop(key, None)
            who = await self.sessions.find(key.removeprefix("session/"))
            if who is not None:
                self.join_soon(who)
        for who in gone.values():
            self.sessions.drop(who)
