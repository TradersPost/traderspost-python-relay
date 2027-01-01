"""What the tests share."""

import asyncio
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest
from traderspost.stream_messages import Message
from traderspost.streaming import Subscription

from tests.app import App
from tests.fake import FakeTradersPost
from traderspost_relay import Person


class World:
    """A pretend TradersPost, and the processes of an app."""

    def __init__(self, fake: FakeTradersPost) -> None:
        self.fake = fake
        self.heard: list[str] = []  # what your own code heard
        self._apps: list[App] = []

    async def app(self, **how: Any) -> App:
        app = App(self.fake, **how)
        self._apps.append(app)

        return await app.start()

    async def with_own_code(self, **how: Any) -> App:
        """An app with code of its own, which hears orders and prices."""

        async def start(who: Person) -> None:
            who.subscribe(Subscription.trading())
            who.subscribe(Subscription.quotes(["AAPL"]))

        async def happened(who: Person, message: Message) -> None:
            self.heard.append(str(message.type))

        return await self.app(**{"always_on": True, "start": start, "happened": happened, **how})

    async def stop(self) -> None:
        await asyncio.gather(*(app.stop() for app in self._apps))
        await self.fake.web.stop()


@pytest.fixture
async def world() -> AsyncIterator[World]:
    fake = FakeTradersPost()
    await fake.web.start(fake)
    world = World(fake)
    yield world
    await world.stop()


async def until(happened: Callable[[], bool], what: str) -> None:
    for _ in range(500):
        if happened():
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"It did not happen: {what}")


def order(*subscriptions: str, **more: Any) -> dict[str, Any]:
    """A message that TradersPost sends about an order."""
    return {
        "type": "order",
        "subscriptions": subscriptions,
        "context": {"connection_account_id": "a", "mode": "paper"},
        "channel": "orders",
        "event": "filled",
        "seq": 70,
        "data": {},
        **more,
    }
