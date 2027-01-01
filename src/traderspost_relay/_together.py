"""One piece of work for all who ask for it at the same time."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Generic, TypeVar

T = TypeVar("T")


class Together(Generic[T]):
    """Does something once for all who ask for it at the same time. It goes on when they give up."""

    def __init__(self, do: Callable[[], Awaitable[T]]) -> None:
        self._do = do
        self._running: asyncio.Task[T] | None = None

    async def run(self) -> T:
        if self._running is None:
            self._running = asyncio.create_task(self._once())
            # Nobody may be left to hear of an error.
            self._running.add_done_callback(lambda done: done.cancelled() or done.exception())

        return await asyncio.shield(self._running)

    async def _once(self) -> T:
        try:
            return await self._do()
        finally:
            self._running = None
