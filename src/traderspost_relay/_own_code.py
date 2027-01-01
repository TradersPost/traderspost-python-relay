"""Your own code runs for a person while it is wanted, and in one process at a time."""

import asyncio
import logging
from collections.abc import Awaitable
from typing import TYPE_CHECKING

from traderspost.stream_messages import Message

from traderspost_relay import _times
from traderspost_relay._vault import StoreFailed, hashed, make_secret

if TYPE_CHECKING:
    from traderspost_relay._member import Member

log = logging.getLogger("traderspost_relay")

_BEHIND = 8192
"""What it may be behind."""


class OwnCode:
    def __init__(self, member: "Member") -> None:
        self._member = member
        self._vault = member.people.vault
        self._times = member.people.times
        self._claim = f"own/{hashed(member.key)}"
        self._holder = make_secret()
        self._working = False  # whether somebody here sees to it that it runs, in this process or another
        self._changed = asyncio.Event()
        self._running: asyncio.Task[None] | None = None  # while it runs here
        self._stopping = False
        # It has a queue of its own, so slow code holds up no device. None wakes it when it must stop.
        self._heard: asyncio.Queue[Message | None] = asyncio.Queue()

    @property
    def runs(self) -> bool:
        return self._running is not None

    def need(self) -> None:
        """Sees to it that it runs somewhere."""
        people = self._member.people
        if people.config.start and people.config.happened and not self._working and not self._member.over:
            self._working = True
            people.work(self._work())

    def look(self) -> None:
        """Looks at once whether it is still wanted."""
        self._changed.set()

    def hear(self, message: Message) -> None:
        if not self.runs or self._stopping:
            return
        if self._heard.qsize() >= _BEHIND:
            log.error("Your own code is too slow: a message of type %s was dropped", message.type)
        else:
            self._heard.put_nowait(message)

    async def _work(self) -> None:
        """Goes on for as long as it is wanted. This process needs the claim. The others ask for the claim too, and get it
        when this one gives it back or dies."""
        claimed = 0.0
        while True:
            self._changed.clear()
            if self._running is not None and self._running.done():
                await self._end(finish=False)  # it was cancelled from within, and begins again
            if not self._member.wanted:
                if self._running is None:
                    self._working = False

                    return
                await self._end(finish=True)

                continue

            asked = self._times.now()
            try:
                mine = await self._vault.claim(self._claim, self._holder, self._times.claim_lasts)
                claimed = asked if mine else claimed
            except StoreFailed as failed:
                log.warning("The store did not say who runs your own code: %s", failed.why)
                # Nobody else gets the claim before it is over. It stops while there is time to ask once more.
                longest = self._times.claim_lasts - self._times.claim_every - _times.STORE
                mine = self._running is not None and self._times.now() - claimed < longest
            if mine and self._running is None and self._member.wanted:
                self._begin()
            elif not mine and self._running is not None:
                await self._end(finish=False)
            try:
                await asyncio.wait_for(self._changed.wait(), self._times.claim_every)
            except asyncio.TimeoutError:
                pass

    def _begin(self) -> None:
        self._stopping = False
        self._heard = asyncio.Queue()
        self._running = asyncio.create_task(self._run(self._heard))

    async def _run(self, heard: asyncio.Queue[Message | None]) -> None:
        config, who = self._member.people.config, self._member.person
        if config.start is None or config.happened is None:
            return
        await self._guard(config.start(who))
        while not self._stopping:
            message = await heard.get()
            if message is not None and not self._stopping:
                await self._guard(config.happened(who, message))

    async def _end(self, *, finish: bool) -> None:
        """The claim stays until your own code has stopped. Otherwise two processes could do the same."""
        running = self._running
        if running is not None:
            self._stopping = True
            self._heard.put_nowait(None)
            # What it does now may be an order, so it can finish that. Not when another process may have the claim.
            if finish:
                await asyncio.wait({running}, timeout=self._times.finish)
            running.cancel()
            while not (await asyncio.wait({running}, timeout=self._times.claim_every))[0]:
                await self._keep_claim()
        self._running = None
        self._member.own_code_ended()
        await self._vault.give_back(self._claim, self._holder)

    async def _keep_claim(self) -> None:
        try:
            if await self._vault.claim(self._claim, self._holder, self._times.claim_lasts):
                return
            why = "it has the claim"
        except StoreFailed as failed:
            why = failed.why
        log.error("Your own code is slow to stop, and may run in another process by now: %s", why)

    async def _guard(self, code: Awaitable[None]) -> None:
        """Keeps the server up when your own code fails."""
        try:
            await code
        except asyncio.CancelledError:
            if not self._stopping:
                log.error("Your own code was cancelled from within, and begins again")
            raise
        except Exception:
            log.exception("Your own code failed")
