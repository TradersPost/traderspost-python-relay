"""Where the sign-ins are kept."""

import time
from datetime import datetime
from typing import Protocol


class Store(Protocol):
    """Keeps what this server must still know after it slept or started again, and shares it with the other processes of
    the app. Make one for the database that you have. The values are encrypted before they come here, so it only has to
    keep bytes.

    Use a database client for asyncio, such as asyncpg, aiomysql or redis.asyncio. With one that blocks, the whole
    server waits for each query.
    """

    async def get(self, key: str, /) -> bytes | None:
        """The value of a key, or None when there is none or its time is over."""
        ...

    async def put(self, key: str, value: bytes, ends: datetime, /) -> None:
        """Keeps a value until ``ends``, in place of the one before."""
        ...

    async def delete(self, key: str, /) -> bool:
        """Takes a value away, and says whether there was one. Of two calls at the same time only one may hear that
        there was."""
        ...

    async def keys(self, prefix: str, /) -> list[str]:
        """The keys that begin with ``prefix``. Only a server that is always on asks."""
        ...

    async def claim(self, key: str, holder: str, seconds: float, /) -> bool:
        """Gives a key to ``holder`` for so many seconds, and says whether it did. It does not when another holder has the
        key and their time is not over. The one who has it may claim it again, for longer, and gives it back with 0
        seconds. It must do this in one step, as an SQL "INSERT ... ON CONFLICT ... DO UPDATE ... WHERE" does. Claims and
        values are apart: a key can have both.
        """
        ...


class MemoryStore:
    """Keeps everything in this process, and forgets it when the process ends. It is what a server uses that is given no
    store."""

    def __init__(self) -> None:
        self._values: dict[str, tuple[bytes, float]] = {}
        self._claims: dict[str, tuple[str, float]] = {}

    async def get(self, key: str, /) -> bytes | None:
        value, ends = self._values.get(key, (b"", 0))

        return value if ends > time.time() else None

    async def put(self, key: str, value: bytes, ends: datetime, /) -> None:
        now = time.time()
        self._values = {old: kept for old, kept in self._values.items() if kept[1] > now}
        self._values[key] = (value, ends.timestamp())

    async def delete(self, key: str, /) -> bool:
        return self._values.pop(key, (b"", 0))[1] > time.time()

    async def keys(self, prefix: str, /) -> list[str]:
        now = time.time()

        return [key for key, (_, ends) in self._values.items() if key.startswith(prefix) and ends > now]

    async def claim(self, key: str, holder: str, seconds: float, /) -> bool:
        now = time.time()
        held_by, ends = self._claims.get(key, (holder, 0))
        if held_by != holder and ends > now:
            return False
        if seconds > 0:
            self._claims[key] = (holder, now + seconds)
        else:
            self._claims.pop(key, None)

        return True
