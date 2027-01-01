"""Encrypts what goes into the store."""

import asyncio
import hashlib
import json
import logging
import secrets
import struct
import time
from collections.abc import AsyncIterator, Awaitable
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, TypeVar

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.hashes import SHA256
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from traderspost_relay import _times
from traderspost_relay._times import Times
from traderspost_relay.refused import Refused
from traderspost_relay.store import MemoryStore, Store

T = TypeVar("T")
log = logging.getLogger("traderspost_relay")

_SHORTEST_SECRET = 32
_NONCE = 12
_TAG = 16
_ENDS = struct.Struct(">Q")
_ASK_AGAIN = 0.2


def make_secret() -> str:
    return secrets.token_hex(32)


def hashed(secret: str) -> str:
    """What stands for a secret in the store, so that a look in the store gives nobody the secret."""
    return hashlib.sha256(secret.encode("utf-8", "replace")).hexdigest()


class StoreFailed(Refused):
    """The store did not answer. Not a 401, as the client would sign out."""

    def __init__(self, why: str) -> None:
        super().__init__(503, "not_ready", "Nothing was sent. Try again in a moment.")
        self.why = why


class Vault:
    """Encrypts with AES-256-GCM. The key of a value is sealed with it, so nobody who can write to the store can put the
    sign-in of one person in the place of another."""

    def __init__(self, store: Store | None, secret: str, times: Times) -> None:
        if store is None:
            store, secret = MemoryStore(), make_secret()
        if len(secret) < _SHORTEST_SECRET:
            raise ValueError(
                "A store needs a secret of 32 characters or more, such as what `openssl rand -hex 32` prints."
            )
        key = HKDF(SHA256(), 32, salt=None, info=b"traderspost python relay store").derive(secret.encode())
        self._store: Store = store
        self._cipher = AESGCM(key)
        self._times = times

    async def save(self, key: str, value: dict[str, Any], ends: float) -> None:
        nonce = secrets.token_bytes(_NONCE)
        # When it ends is sealed too, for a store that gives a value for too long.
        plain = _ENDS.pack(int(ends)) + json.dumps(value).encode()
        sealed = nonce + self._cipher.encrypt(nonce, plain, key.encode())
        await self._ask(self._store.put(key, sealed, datetime.fromtimestamp(int(ends), timezone.utc)))

    async def load(self, key: str) -> Any | None:
        """A value, or None when there is none. One that was sealed with another secret counts as none, so that people
        sign in again."""
        sealed = await self._ask(self._store.get(key))
        if sealed is None:
            return None
        try:
            if len(sealed) < _NONCE + _TAG + _ENDS.size:
                raise InvalidTag
            plain = self._cipher.decrypt(sealed[:_NONCE], sealed[_NONCE:], key.encode())
        except InvalidTag:
            log.warning("Something in the store was saved with another secret, and is left out.")

            return None
        if _ENDS.unpack_from(plain)[0] <= self._times.now():
            return None

        return json.loads(plain[_ENDS.size :])

    async def take(self, key: str) -> Any | None:
        """Loads a value that works once."""
        value = await self.load(key)

        return value if value is not None and await self.delete(key) else None

    async def delete(self, key: str) -> bool:
        return await self._ask(self._store.delete(key))

    async def keys(self, prefix: str) -> list[str]:
        return await self._ask(self._store.keys(prefix))

    async def claim(self, key: str, holder: str, seconds: float) -> bool:
        return await self._ask(self._store.claim(key, holder, seconds))

    async def give_back(self, key: str, holder: str) -> None:
        try:
            await self.claim(key, holder, 0)
        except StoreFailed as failed:
            log.warning("A claim was not given back, and runs out by itself: %s", failed.why)

    @asynccontextmanager
    async def alone(self, key: str, seconds: float) -> AsyncIterator[None]:
        """Waits until this process has the key for itself, and gives it back at the end."""
        holder = make_secret()
        until = time.monotonic() + 2 * seconds
        while not await self.claim(key, holder, seconds):
            if time.monotonic() > until:
                raise StoreFailed("Another process has the claim for too long.")
            await asyncio.sleep(_ASK_AGAIN)
        try:
            yield
        finally:
            await self.give_back(key, holder)

    @staticmethod
    async def _ask(question: Awaitable[T]) -> T:
        try:
            return await asyncio.wait_for(question, _times.STORE)
        except asyncio.TimeoutError:
            raise StoreFailed("The store did not answer in time.") from None
        except Exception as why:
            raise StoreFailed(f"{type(why).__name__}: {why}") from why
